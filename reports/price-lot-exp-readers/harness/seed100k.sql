-- seed100k.sql : 100,000 trades on 5 devnet markets (20k each), 200 traders, created_at spread over the last
-- 10 days, deterministic (setseed). 10% of rows have price_lot_exp NULL and hold the per-LOT price (the
-- migration's contract for legacy rows); 90% hold the per-TOKEN price with price_lot_exp 0 (what
-- insertTradeRow.toDbRow writes today). Ground truth lives in ple_truth (id -> lot_exp k, per-token price).
--   psql -v mode=oldest  : NULL rows are the oldest 10% by time (realistic: written before 20261120)
--   psql -v mode=random  : NULL rows are a random 10% (worst mix inside every window)
-- size = engine Q in lots at 1e6 (indexer lotScale.ts:34). True notional = |size|/1e6 * p_tok * 10^k.
\set ON_ERROR_STOP 1
BEGIN;
TRUNCATE trades, market_stats CASCADE;
DROP TABLE IF EXISTS ple_truth, ple_mkt;
DELETE FROM markets WHERE slab_address LIKE 'PLXk%';
CREATE TABLE ple_mkt (slab text PRIMARY KEY, k int, p_tok numeric);
INSERT INTO ple_mkt VALUES
  ('PLXk0a1111111111111111111111111111111111111', 0, 150),        -- SOL-like, no lot
  ('PLXk0b1111111111111111111111111111111111111', 0, 1),
  ('PLXk2a1111111111111111111111111111111111111', 2, 0.5),
  ('PLXk4a1111111111111111111111111111111111111', 4, 0.01),
  ('PLXk6a1111111111111111111111111111111111111', 6, 0.000002);
INSERT INTO markets (slab_address, mint_address, deployer, symbol, name, network)
SELECT slab, 'PLXMint' || k || substr(slab, 6, 2) || repeat('1', 33), 'PLXDeployer111111111111111111111111111111111', 'K' || k, 'lot_exp ' || k, 'devnet' FROM ple_mkt;
SELECT setseed(0.4242);
CREATE TEMP TABLE g AS
SELECT i, m.slab, m.k, m.p_tok,
       -- +-5% price noise so bars and per-row checks are not degenerate
       round(m.p_tok * (0.95 + random()::numeric * 0.10), 12) AS p,
       (1 + floor(random() * 50000))::bigint * 1000 AS size_q,     -- 0.001 .. 50 lots
       'PLXTrader' || lpad((floor(random() * 200))::int::text, 3, '0') AS trader,
       now() - (random() * interval '10 days') AS ts,
       random() AS r
FROM generate_series(1, 100000) i
JOIN ple_mkt m ON m.slab = (SELECT slab FROM ple_mkt ORDER BY slab OFFSET (i % 5) LIMIT 1);
CREATE TEMP TABLE g2 AS
SELECT g.*, CASE WHEN :'mode' = 'oldest' THEN (row_number() OVER (ORDER BY ts)) <= 10000
                 ELSE (row_number() OVER (ORDER BY r)) <= 10000 END AS legacy
FROM g;
CREATE TABLE ple_truth AS
SELECT gen_random_uuid() AS id, slab, k, p AS p_tok, size_q, trader, ts, legacy FROM g2;
INSERT INTO trades (id, slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index,
                    is_liquidation, size_provenance, network, created_at, price_lot_exp)
SELECT id, slab, trader, CASE WHEN size_q % 2000 = 0 THEN 'long' ELSE 'short' END, size_q,
       CASE WHEN legacy THEN p_tok * power(10::numeric, k) ELSE p_tok END,
       0, 'sig' || id, 0, 0, false, 'matcher_exact', 'devnet', ts,
       CASE WHEN legacy THEN NULL ELSE 0 END
FROM ple_truth;
COMMIT;
ANALYZE trades;
SELECT count(*) AS rows, count(*) FILTER (WHERE price_lot_exp IS NULL) AS null_rows,
       count(*) FILTER (WHERE price_lot_exp = 0) AS ple0_rows,
       count(*) FILTER (WHERE price_lot_exp IS NULL AND created_at >= now() - interval '24 hours') AS null_24h,
       count(*) FILTER (WHERE price_lot_exp IS NULL AND created_at >= now() - interval '7 days') AS null_7d
FROM trades;
