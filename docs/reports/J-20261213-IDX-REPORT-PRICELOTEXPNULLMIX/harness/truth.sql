-- Ground truth for the fixture (k map is the fixture's chain lot_exp; the DB has no lot_exp column) plus the
-- indexer's own SQL readers of trades.
CREATE TEMP TABLE k_map(slab text PRIMARY KEY, k int);
INSERT INTO k_map VALUES ('PLXMixLot6Mkt111111111111111111111111111111', 6), ('PLXMixLot0Ctl111111111111111111111111111111', 0);
CREATE TEMP VIEW t AS
SELECT tr.*, km.k,
       tr.price / power(10::numeric, COALESCE(tr.price_lot_exp, km.k)) AS token_px,
       abs(tr.size) / 1e6 * tr.price * power(10::numeric, km.k - COALESCE(tr.price_lot_exp, km.k)) AS notional
FROM trades tr JOIN k_map km ON km.slab = tr.slab_address;

\echo '== truth per market, 24h'
SELECT slab_address, k, count(*) AS n, sum(abs(size)) AS vol_q, round(sum(notional), 6) AS usd_24h,
       count(*) FILTER (WHERE price_lot_exp IS NULL) AS n_null, round(sum(notional) FILTER (WHERE price_lot_exp IS NULL), 6) AS usd_null,
       (array_agg(token_px ORDER BY created_at DESC, id DESC))[1] AS last_token_px
FROM t WHERE created_at > now() - interval '24 hours' GROUP BY 1, 2 ORDER BY 1;
\echo '== truth all-time (stats aggregate window check) and per trader'
SELECT round(sum(notional) FILTER (WHERE created_at > now() - interval '24 hours'), 6) AS usd_24h_all_mkts,
       round(sum(notional), 6) AS usd_alltime_all_mkts FROM t;
SELECT trader, round(sum(notional) FILTER (WHERE created_at > now() - interval '24 hours'), 6) AS usd_24h,
       round(sum(notional), 6) AS usd_alltime, count(*) AS n FROM t GROUP BY 1 ORDER BY 3 DESC;

\echo '== indexer volume_24h_by_slab(devnet) (size only)'
SELECT * FROM public.volume_24h_by_slab('devnet') ORDER BY 1;

\echo '== backfill sizing (local fixture only; read-only)'
-- Rows a backfill must touch = NULL-ple priced rows on a market whose chain lot_exp k > 0. On k = 0 markets a NULL
-- row is already per token: set ple = 0 without changing price (cosmetic). Formula per row, k from chain:
--   option P (keep per-token convention): price := price / 10^k, price_lot_exp := 0
--   option L (no price rewrite):          price_lot_exp := k
SELECT km.k, count(*) FILTER (WHERE tr.price_lot_exp IS NULL AND tr.price IS NOT NULL) AS null_priced_rows,
       count(*) FILTER (WHERE tr.price_lot_exp IS NULL AND tr.price IS NULL) AS null_markers,
       count(*) FILTER (WHERE tr.price_lot_exp IS NULL AND tr.price IS NOT NULL AND km.k > 0) AS rows_needing_unit_fix,
       min(tr.created_at) FILTER (WHERE tr.price_lot_exp IS NULL) AS oldest_null,
       max(tr.created_at) FILTER (WHERE tr.price_lot_exp IS NULL) AS newest_null
FROM trades tr JOIN k_map km ON km.slab = tr.slab_address GROUP BY 1 ORDER BY 1;
