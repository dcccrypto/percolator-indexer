-- Seed for IDX-PERF-REPORT-STOREDLEGSREALPGPLANS (scratch PG16 only). Deterministic (setseed).
-- Volumes: 200 markets, 50,000 traders, 5,000,000 trades over 90 days, inserted in created_at order
-- (the indexer appends in time order, so heap/BRIN correlation is realistic).
--   bulk     : 4,887,000 rows. tx legs as the devnet census: 90 % 1 leg, 10 % 2-3 legs sharing tx_signature.
--              trader skew floor(50000*r^2) (top wallet ~0.45 %), market skew floor(200*r^1.5),
--              asset 80 % 0 / 20 % 0..3, 1 % liquidation markers (NULL side/size/price), network devnet.
--   whale    : 100,000 fills of ONE (trader, slab, asset) spread over the 90 days (a market maker / bot,
--              the 1000x user-flow case: fetchTraderPositionEvidence pages it 100 times).
--   split    : 10 txs x 1,200 legs (one split order: page 2 of fetchStoredLegs), 100 txs x 30 legs.
-- Indexes are dropped for the load and rebuilt afterwards (same definitions, captured from the catalog),
-- which equals the db/manual CONCURRENTLY build on the hosted table; then VACUUM ANALYZE (visibility map set).
\timing on
\set ON_ERROR_STOP on
SET work_mem = '1GB';
SET session_replication_role = replica;   -- skip the markets FK trigger during the bulk load only
SELECT setseed(0.1212);

INSERT INTO public.markets (slab_address, mint_address, deployer, symbol, network)
SELECT 'Slab' || lpad(m::text, 4, '0') || substr(md5('slab' || m), 1, 36),
       'Mint' || substr(md5('mint' || m), 1, 40),
       'Depl' || substr(md5('depl' || m), 1, 40),
       'M' || m, 'devnet'
FROM generate_series(0, 199) m;

CREATE TEMP TABLE idx_defs AS
  SELECT indexrelid::regclass::text AS name, pg_get_indexdef(indexrelid) AS def,
         (SELECT conname FROM pg_constraint c WHERE c.conindid = i.indexrelid AND c.conrelid = i.indrelid) AS con
  FROM pg_index i WHERE indrelid = 'public.trades'::regclass;
SELECT name, con FROM idx_defs ORDER BY 1;
DO $$ DECLARE r record; BEGIN
  FOR r IN SELECT * FROM idx_defs LOOP
    IF r.con IS NOT NULL THEN EXECUTE format('ALTER TABLE public.trades DROP CONSTRAINT %I', r.con);
    ELSE EXECUTE format('DROP INDEX public.%I', r.name); END IF;
  END LOOP; END $$;

CREATE TEMP TABLE seed_rows AS
SELECT * FROM (
  -- bulk
  SELECT 'Slab' || lpad(mk::text, 4, '0') || substr(md5('slab' || mk), 1, 36) AS slab,
         'Trdr' || lpad(tr::text, 5, '0') || substr(md5('trdr' || tr), 1, 35) AS trader,
         md5('sig' || t) || md5('gis' || t) || substr(md5('x' || t), 1, 24) AS sig,
         asset, leg, (random() < 0.01) AS liq, ts
  FROM (
    SELECT t,
           floor(200 * power(random(), 1.5))::int AS mk,
           floor(50000 * power(random(), 2))::int AS tr,
           CASE WHEN random() < 0.2 THEN floor(random() * 4)::int ELSE 0 END AS asset,
           CASE WHEN random() < 0.1 THEN 2 + floor(random() * 2)::int ELSE 1 END AS nlegs,
           now() - random() * interval '90 days' AS ts
    FROM generate_series(1, 4500000) t
  ) tx
  CROSS JOIN LATERAL generate_series(0, tx.nlegs - 1) leg
  ORDER BY tx.t, leg
  LIMIT 4887000
) b
UNION ALL
-- whale: one (trader, slab, asset), 100k single-leg fills
SELECT 'Slab0001' || substr(md5('slab' || 1), 1, 36), 'WhaleMM' || substr(md5('whale'), 1, 37),
       md5('wsig' || w) || md5('giws' || w) || substr(md5('w' || w), 1, 24), 0, 0, false,
       now() - random() * interval '90 days'
FROM generate_series(1, 100000) w
UNION ALL
-- split orders: 10 x 1200 legs, 100 x 30 legs (one tx = one slot = one timestamp)
SELECT 'Slab0000' || substr(md5('slab' || 0), 1, 36),
       'Trdr' || lpad((s % 500)::text, 5, '0') || substr(md5('trdr' || (s % 500)), 1, 35),
       'SPLIT' || lpad(s::text, 4, '0') || md5('split' || s) || md5('tilps' || s) || substr(md5('s' || s), 1, 15),
       0, leg, false, now() - (s * interval '7 hours')
FROM generate_series(1, 110) s
CROSS JOIN LATERAL generate_series(0, CASE WHEN s <= 10 THEN 1199 ELSE 29 END) leg;

INSERT INTO public.trades (slab_address, trader, side, size, price, fee, tx_signature, asset_index,
                           leg_index, is_liquidation, network, created_at, size_provenance)
SELECT slab, trader,
       CASE WHEN liq THEN NULL WHEN random() < 0.5 THEN 'long' ELSE 'short' END,
       CASE WHEN liq THEN NULL ELSE (1 + floor(random() * 1e9))::numeric END,
       CASE WHEN liq THEN NULL ELSE (1 + floor(random() * 2e8))::numeric END,
       CASE WHEN liq THEN 0 ELSE floor(random() * 1e5)::numeric END,
       sig, asset, leg, liq, 'devnet', ts,
       CASE WHEN liq THEN NULL ELSE 'matcher_exact' END
FROM seed_rows ORDER BY ts;
DROP TABLE seed_rows;
RESET session_replication_role;

SET max_parallel_maintenance_workers = 4;
DO $$ DECLARE r record; BEGIN
  FOR r IN SELECT * FROM idx_defs ORDER BY con NULLS LAST LOOP
    EXECUTE r.def;
    IF r.con IS NOT NULL THEN
      EXECUTE format('ALTER TABLE public.trades ADD CONSTRAINT %I PRIMARY KEY USING INDEX %I', r.con, r.name);
    END IF;
  END LOOP; END $$;

VACUUM (ANALYZE) public.trades;
VACUUM (ANALYZE) public.markets;
SELECT count(*) AS trades, count(DISTINCT trader) AS traders, count(DISTINCT slab_address) AS markets,
       count(DISTINCT tx_signature) AS txs, count(*) FILTER (WHERE is_liquidation) AS markers
FROM public.trades;
SELECT indexrelid::regclass AS idx, pg_size_pretty(pg_relation_size(indexrelid)) AS size
FROM pg_index WHERE indrelid = 'public.trades'::regclass ORDER BY 1;
SELECT pg_size_pretty(pg_relation_size('public.trades')) AS heap;
