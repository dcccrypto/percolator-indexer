-- =============================================================================
-- KPI views (O-KPI-VIEWS / PROD-001): traction measures derived from the event history the indexer already keeps
-- (trades, markets, lp_vault_events). Read-only: no table is changed, nothing is written, no money path is touched.
-- Idempotent (CREATE OR REPLACE); safe to apply before or after the devnet run, and re-derivable at any time.
--
-- DEFINITIONS (proposed, pending the founder's confirmation; every threshold is a function parameter, none is hard-coded
-- in a view body. Defaults below are the proposed values.)
--   fill               a trades row with is_liquidation = false and a size. Liquidation markers carry no size/price.
--   creator            markets.deployer (the wallet that signed the slab's creation tx; see GAPS 2).
--   creator self-trade a fill whose trader = the market's deployer. Excluded from every count below unless the column
--                      name says _incl_creator / creator_.
--   notional_usd       |size| / 1e6 * price   (size = engine lots at POS_SCALE 1e6, price = quote per token; see GAPS 1)
--   launched market    created AND its first non-creator fill is within p_window (default 30 days) of markets.created_at.
--                      "pending" = not yet launched but the window has not closed at p_as_of.
--   active market      over the trailing p_window (default 30 days) ending at p_as_of: >= p_min_fills non-creator fills
--                      (default 10), >= p_min_traders distinct non-creator wallets (default 3) and >= p_min_notional
--                      notional_usd (default 2500). All three inclusive.
--   volume             notional_usd, per UTC day, rolling over p_days (default 30) and cumulative.
--   trader             a wallet with >= 1 non-creator fill. new = its first such fill ever falls in that week.
--   D<n> return        of the traders whose first fill was on UTC day d0 and d0 + n < UTC day of p_as_of (matured), the
--                      share with a non-creator fill on a later UTC day within (d0, d0 + n]. Cohorts are by first-fill week.
--   LP depositor       a wallet with a lp_vault_events kind = 'deposit' (the Earn vault); bond deposits are not LP deposits.
--   week               ISO week start (Monday), UTC. Day: UTC. Every object is grouped by network (devnet / mainnet).
--   Markets with indexer_excluded = true are left out of everything.
--
-- GAPS (also listed in the PR / RESULT.md)
--   1. Notional needs the market's lot_exp (price is per 10^lot_exp tokens; position size is in lots), which is not stored
--      in the database. This file prices every fill as size/1e6 * price, which is exact for lot_exp = 0 markets and
--      UNDERSTATES notional by 10^lot_exp for markets with lot_exp > 0. Fix path: store lot_exp on markets and change the
--      one expression in kpi_fills. Fills with no price add 0 notional but still count as fills. size_provenance
--      'matcher_request_upper_bound' sizes are upper bounds, not exact (exposed on kpi_fills).
--   2. Creator self-trade exclusion matches trader = markets.deployer. deployer is the creation-tx signer when the indexer
--      could find it, else header.admin / marketauth (a keyless PDA for wizard markets), in which case no trader can match
--      and nothing is excluded. A creator trading from a second wallet cannot be detected from this data.
--   3. markets.created_at is when the indexer registered the market, not the on-chain creation time; a market discovered
--      late (backfill) gets a late created_at, which makes its launch window start later.
--   4. A trade row is one wallet's side of a fill; if both counterparties of a fill are indexed as rows, the fill and its
--      notional count twice. (The v22 indexer writes the taker/trader leg only.)
--   5. Fills before indexing started are absent; trades.created_at is the indexed time of the fill (block time when known).
--   6. kpi_volume_series has one row per day from the first to the last day that has a fill (no rows after the last fill).
--
-- Access: service_role only, like every wallet-keyed table here (views are security_invoker, so they never widen what the
-- caller can read). The launch app / dashboards read them server-side.
-- =============================================================================

CREATE OR REPLACE FUNCTION public.kpi_day_utc(p_ts timestamptz) RETURNS date
  LANGUAGE sql IMMUTABLE PARALLEL SAFE
  AS $$ SELECT (p_ts AT TIME ZONE 'UTC')::date $$;

CREATE OR REPLACE FUNCTION public.kpi_week_utc(p_ts timestamptz) RETURNS date
  LANGUAGE sql IMMUTABLE PARALLEL SAFE
  AS $$ SELECT date_trunc('week', p_ts AT TIME ZONE 'UTC')::date $$;

-- Base: every real fill of every non-excluded market, with the creator flag and the notional (the one place both are decided).
CREATE OR REPLACE VIEW public.kpi_fills WITH (security_invoker = true) AS
SELECT
  t.network,
  t.slab_address,
  m.deployer                               AS creator,
  t.trader,
  t.created_at                             AS filled_at,
  (t.trader = m.deployer)                  AS is_creator_fill,
  abs(t.size)                              AS size_q,
  abs(t.size) / 1000000 * COALESCE(t.price, 0) AS notional_usd,
  t.size_provenance
FROM public.trades t
JOIN public.markets m ON m.slab_address = t.slab_address
WHERE t.is_liquidation = false
  AND t.size IS NOT NULL
  AND t.created_at IS NOT NULL
  AND m.indexer_excluded = false;

-- Markets launched per week: raw (created) and qualified (first non-creator fill within p_window).
CREATE OR REPLACE FUNCTION public.kpi_markets_launched_weekly(
  p_window interval DEFAULT '30 days',
  p_as_of  timestamptz DEFAULT now()
) RETURNS TABLE (network text, week date, markets_created bigint, markets_launched bigint, markets_pending bigint)
  LANGUAGE sql STABLE SECURITY INVOKER SET search_path = public
  AS $$
  WITH first_fill AS (
    SELECT f.slab_address, min(f.filled_at) AS first_nc_fill
    FROM public.kpi_fills f
    WHERE NOT f.is_creator_fill AND f.filled_at <= p_as_of
    GROUP BY f.slab_address
  )
  SELECT m.network,
         public.kpi_week_utc(m.created_at),
         count(*),
         count(*) FILTER (WHERE ff.first_nc_fill <= m.created_at + p_window),
         count(*) FILTER (WHERE (ff.first_nc_fill IS NULL OR ff.first_nc_fill > m.created_at + p_window)
                            AND m.created_at + p_window > p_as_of)
  FROM public.markets m
  LEFT JOIN first_fill ff ON ff.slab_address = m.slab_address
  WHERE m.indexer_excluded = false AND m.created_at IS NOT NULL AND m.created_at <= p_as_of
  GROUP BY 1, 2
$$;

-- Per-market activity over the trailing p_window ending at p_as_of. Backs the active-market list and the 30-day notional.
CREATE OR REPLACE FUNCTION public.kpi_market_activity(
  p_window interval DEFAULT '30 days',
  p_as_of  timestamptz DEFAULT now()
) RETURNS TABLE (network text, slab_address text, creator text, fills bigint, traders bigint, notional_usd numeric,
                 creator_fills bigint, creator_notional_usd numeric)
  LANGUAGE sql STABLE SECURITY INVOKER SET search_path = public
  AS $$
  SELECT m.network, m.slab_address, m.deployer,
         count(f.trader) FILTER (WHERE NOT f.is_creator_fill),
         count(DISTINCT f.trader) FILTER (WHERE NOT f.is_creator_fill),
         COALESCE(sum(f.notional_usd) FILTER (WHERE NOT f.is_creator_fill), 0),
         count(f.trader) FILTER (WHERE f.is_creator_fill),
         COALESCE(sum(f.notional_usd) FILTER (WHERE f.is_creator_fill), 0)
  FROM public.markets m
  LEFT JOIN public.kpi_fills f
         ON f.slab_address = m.slab_address AND f.filled_at > p_as_of - p_window AND f.filled_at <= p_as_of
  WHERE m.indexer_excluded = false AND (m.created_at IS NULL OR m.created_at <= p_as_of)
  GROUP BY m.network, m.slab_address, m.deployer
$$;

CREATE OR REPLACE VIEW public.kpi_market_notional_30d WITH (security_invoker = true) AS
SELECT * FROM public.kpi_market_activity('30 days', now());

-- Active markets: all three thresholds are parameters (inclusive).
CREATE OR REPLACE FUNCTION public.kpi_active_markets(
  p_min_fills    integer DEFAULT 10,
  p_min_traders  integer DEFAULT 3,
  p_min_notional numeric DEFAULT 2500,
  p_window       interval DEFAULT '30 days',
  p_as_of        timestamptz DEFAULT now()
) RETURNS TABLE (network text, slab_address text, creator text, fills bigint, traders bigint, notional_usd numeric)
  LANGUAGE sql STABLE SECURITY INVOKER SET search_path = public
  AS $$
  SELECT a.network, a.slab_address, a.creator, a.fills, a.traders, a.notional_usd
  FROM public.kpi_market_activity(p_window, p_as_of) a
  WHERE a.fills >= p_min_fills AND a.traders >= p_min_traders AND a.notional_usd >= p_min_notional
$$;

-- Creators per week (distinct deployers of non-excluded markets); new = their first market is in that week.
CREATE OR REPLACE VIEW public.kpi_creators_weekly WITH (security_invoker = true) AS
WITH mk AS (
  SELECT m.network, m.deployer, m.created_at FROM public.markets m
  WHERE m.indexer_excluded = false AND m.created_at IS NOT NULL
), firsts AS (
  SELECT network, deployer, min(created_at) AS first_at FROM mk GROUP BY network, deployer
)
SELECT mk.network,
       public.kpi_week_utc(mk.created_at)                                   AS week,
       count(DISTINCT mk.deployer)                                          AS creators,
       count(DISTINCT mk.deployer) FILTER (
         WHERE public.kpi_week_utc(f.first_at) = public.kpi_week_utc(mk.created_at)) AS new_creators
FROM mk JOIN firsts f ON f.network = mk.network AND f.deployer = mk.deployer
GROUP BY mk.network, public.kpi_week_utc(mk.created_at);

-- Traders per week (non-creator fills); new = first such fill ever is in that week.
CREATE OR REPLACE VIEW public.kpi_traders_weekly WITH (security_invoker = true) AS
WITH nc AS (
  SELECT network, trader, public.kpi_week_utc(filled_at) AS wk FROM public.kpi_fills WHERE NOT is_creator_fill
), firsts AS (
  SELECT network, trader, min(wk) AS first_wk FROM nc GROUP BY network, trader
)
SELECT nc.network, nc.wk AS week,
       count(DISTINCT nc.trader)                                          AS traders,
       count(DISTINCT nc.trader) FILTER (WHERE f.first_wk = nc.wk)         AS new_traders
FROM nc JOIN firsts f ON f.network = nc.network AND f.trader = nc.trader
GROUP BY nc.network, nc.wk;

-- D<p_days> trader return by first-fill week (matured cohorts only; return_rate is NULL until someone has matured).
CREATE OR REPLACE FUNCTION public.kpi_trader_return(
  p_days  integer DEFAULT 7,
  p_as_of timestamptz DEFAULT now()
) RETURNS TABLE (network text, cohort_week date, cohort_traders bigint, matured_traders bigint, returned_traders bigint,
                 return_rate numeric)
  LANGUAGE sql STABLE SECURITY INVOKER SET search_path = public
  AS $$
  WITH f AS (
    SELECT k.network, k.trader, public.kpi_day_utc(k.filled_at) AS day
    FROM public.kpi_fills k WHERE NOT k.is_creator_fill AND k.filled_at <= p_as_of
  ), firsts AS (
    SELECT network, trader, min(day) AS d0 FROM f GROUP BY network, trader
  ), t AS (
    SELECT fi.network, fi.d0,
           (fi.d0 + p_days < public.kpi_day_utc(p_as_of)) AS matured,
           EXISTS (SELECT 1 FROM f WHERE f.network = fi.network AND f.trader = fi.trader
                     AND f.day > fi.d0 AND f.day <= fi.d0 + p_days) AS returned
    FROM firsts fi
  )
  SELECT t.network,
         date_trunc('week', t.d0::timestamp)::date,
         count(*),
         count(*) FILTER (WHERE t.matured),
         count(*) FILTER (WHERE t.matured AND t.returned),
         (count(*) FILTER (WHERE t.matured AND t.returned))::numeric / NULLIF(count(*) FILTER (WHERE t.matured), 0)
  FROM t
  GROUP BY t.network, date_trunc('week', t.d0::timestamp)::date
$$;

CREATE OR REPLACE VIEW public.kpi_trader_return_d7  WITH (security_invoker = true) AS SELECT * FROM public.kpi_trader_return(7,  now());
CREATE OR REPLACE VIEW public.kpi_trader_return_d30 WITH (security_invoker = true) AS SELECT * FROM public.kpi_trader_return(30, now());

-- Volume per UTC day (rows only for days with a fill).
CREATE OR REPLACE VIEW public.kpi_volume_daily WITH (security_invoker = true) AS
SELECT network,
       public.kpi_day_utc(filled_at)                                                    AS day,
       count(*) FILTER (WHERE NOT is_creator_fill)                                      AS fills,
       COALESCE(sum(notional_usd) FILTER (WHERE NOT is_creator_fill), 0)                AS notional_usd,
       count(*)                                                                         AS fills_incl_creator,
       COALESCE(sum(notional_usd), 0)                                                   AS notional_usd_incl_creator
FROM public.kpi_fills
GROUP BY network, public.kpi_day_utc(filled_at);

-- Daily, rolling p_days and cumulative volume on a dense series (a row for every day, zero where there was no fill).
CREATE OR REPLACE FUNCTION public.kpi_volume_series(p_days integer DEFAULT 30)
RETURNS TABLE (network text, day date, fills bigint, notional_usd numeric, fills_incl_creator bigint,
               notional_usd_incl_creator numeric, rolling_notional_usd numeric, rolling_notional_usd_incl_creator numeric,
               cumulative_notional_usd numeric, cumulative_notional_usd_incl_creator numeric)
  LANGUAGE sql STABLE SECURITY INVOKER SET search_path = public
  AS $$
  WITH bounds AS (
    SELECT v.network, min(v.day) AS lo, max(v.day) AS hi FROM public.kpi_volume_daily v GROUP BY v.network
  ), d AS (
    SELECT b.network, g::date AS day
    FROM bounds b, generate_series(b.lo::timestamp, b.hi::timestamp, interval '1 day') g
  ), s AS (
    SELECT d.network, d.day,
           COALESCE(v.fills, 0) AS fills, COALESCE(v.notional_usd, 0) AS notional_usd,
           COALESCE(v.fills_incl_creator, 0) AS fills_incl_creator,
           COALESCE(v.notional_usd_incl_creator, 0) AS notional_usd_incl_creator
    FROM d LEFT JOIN public.kpi_volume_daily v ON v.network = d.network AND v.day = d.day
  )
  SELECT s.network, s.day, s.fills, s.notional_usd, s.fills_incl_creator, s.notional_usd_incl_creator,
         sum(s.notional_usd) OVER w_roll,
         sum(s.notional_usd_incl_creator) OVER w_roll,
         sum(s.notional_usd) OVER w_cum,
         sum(s.notional_usd_incl_creator) OVER w_cum
  FROM s
  WINDOW w_roll AS (PARTITION BY s.network ORDER BY s.day ROWS BETWEEN (p_days - 1) PRECEDING AND CURRENT ROW),
         w_cum  AS (PARTITION BY s.network ORDER BY s.day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
$$;

-- LP depositors per week (Earn vault deposits; block_time, else the time the indexer saw the event).
CREATE OR REPLACE VIEW public.kpi_lp_depositors_weekly WITH (security_invoker = true) AS
WITH d AS (
  SELECT e.network, e.user_wallet, public.kpi_week_utc(COALESCE(e.block_time, e.created_at)) AS wk
  FROM public.lp_vault_events e WHERE e.kind = 'deposit'
), firsts AS (
  SELECT network, user_wallet, min(wk) AS first_wk FROM d GROUP BY network, user_wallet
)
SELECT d.network, d.wk AS week,
       count(DISTINCT d.user_wallet)                                            AS depositors,
       count(DISTINCT d.user_wallet) FILTER (WHERE f.first_wk = d.wk)           AS new_depositors,
       count(*)                                                                 AS deposits
FROM d JOIN firsts f ON f.network = d.network AND f.user_wallet = d.user_wallet
GROUP BY d.network, d.wk;

-- Access: service_role only (functions default to PUBLIC execute, and Supabase default privileges also grant anon).
DO $$
DECLARE o text;
BEGIN
  FOREACH o IN ARRAY ARRAY[
    'public.kpi_fills', 'public.kpi_market_notional_30d', 'public.kpi_creators_weekly', 'public.kpi_traders_weekly',
    'public.kpi_trader_return_d7', 'public.kpi_trader_return_d30', 'public.kpi_volume_daily', 'public.kpi_lp_depositors_weekly'
  ] LOOP
    EXECUTE format('REVOKE ALL ON TABLE %s FROM PUBLIC, anon, authenticated', o);
    EXECUTE format('GRANT SELECT ON TABLE %s TO service_role', o);
  END LOOP;
  FOREACH o IN ARRAY ARRAY[
    'public.kpi_day_utc(timestamptz)', 'public.kpi_week_utc(timestamptz)',
    'public.kpi_markets_launched_weekly(interval,timestamptz)', 'public.kpi_market_activity(interval,timestamptz)',
    'public.kpi_active_markets(integer,integer,numeric,interval,timestamptz)',
    'public.kpi_trader_return(integer,timestamptz)', 'public.kpi_volume_series(integer)'
  ] LOOP
    EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC, anon, authenticated', o);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO service_role', o);
  END LOOP;
END $$;
