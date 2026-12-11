-- Seed: 50 markets, 20k traders, exactly 1,000,000 trades over 30 days, one generate_series pass.
-- Deterministic (setseed). Indexes stay in place (the hosted table has them), rows go in created_at order
-- (the indexer appends in time order, so BRIN/heap correlation is realistic).
--   trader   : skewed, idx = floor(20000 * r^2)  -> top trader ~0.7 % of fills
--   market   : skewed, idx = floor(50 * r^1.5)
--   tx legs  : 90 % 1 leg, 10 % 2-3 legs sharing tx_signature (leg_index 0..2)
--   asset    : 80 % asset 0, 20 % assets 0..3
--   markers  : 1 % is_liquidation with NULL side/size/price (as v17/v2.2 markers)
--   network  : all 'devnet' (only network the v2.2 indexer writes today)
\timing on
SELECT setseed(0.1211);

INSERT INTO public.markets (slab_address, mint_address, deployer, symbol, network)
SELECT 'Slab' || lpad(m::text, 4, '0') || substr(md5('slab' || m), 1, 36),
       'Mint' || substr(md5('mint' || m), 1, 40),
       'Depl' || substr(md5('depl' || m), 1, 40),
       'M' || m, 'devnet'
FROM generate_series(0, 49) m;

INSERT INTO public.trades (slab_address, trader, side, size, price, fee, tx_signature, asset_index,
                           leg_index, is_liquidation, network, created_at, size_provenance)
SELECT slab, trader,
       CASE WHEN liq THEN NULL WHEN random() < 0.5 THEN 'long' ELSE 'short' END,
       CASE WHEN liq THEN NULL ELSE (1 + floor(random() * 1e9))::numeric END,
       CASE WHEN liq THEN NULL ELSE (1 + floor(random() * 2e8))::numeric END,
       CASE WHEN liq THEN 0 ELSE floor(random() * 1e5)::numeric END,
       sig, asset, leg, liq, 'devnet', ts,
       CASE WHEN liq THEN NULL ELSE 'matcher_exact' END
FROM (
  SELECT 'Slab' || lpad(mk::text, 4, '0') || substr(md5('slab' || mk), 1, 36) AS slab,
         'Trdr' || lpad(tr::text, 5, '0') || substr(md5('trdr' || tr), 1, 35) AS trader,
         md5('sig' || t) || md5('gis' || t) || substr(md5('x' || t), 1, 24) AS sig,
         tx.t, asset, leg, (random() < 0.01) AS liq, ts
  FROM (
    SELECT t,
           floor(50 * power(random(), 1.5))::int AS mk,
           floor(20000 * power(random(), 2))::int AS tr,
           CASE WHEN random() < 0.2 THEN floor(random() * 4)::int ELSE 0 END AS asset,
           CASE WHEN random() < 0.1 THEN 2 + floor(random() * 2)::int ELSE 1 END AS nlegs,
           now() - random() * interval '30 days' AS ts
    FROM generate_series(1, 920000) t
  ) tx
  CROSS JOIN LATERAL generate_series(0, tx.nlegs - 1) leg
  ORDER BY tx.t, leg
  LIMIT 1000000
) s
ORDER BY ts;

VACUUM (ANALYZE) public.trades;
VACUUM (ANALYZE) public.markets;
SELECT count(*) AS trades, count(DISTINCT trader) AS traders, count(DISTINCT slab_address) AS markets,
       count(*) FILTER (WHERE created_at >= now() - interval '24 hours') AS last_24h,
       count(*) FILTER (WHERE is_liquidation) AS markers
FROM public.trades;
