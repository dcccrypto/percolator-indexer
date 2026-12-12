-- Deterministic bench inputs (picked by rank / md5 order, never random). One row per (rcase, i);
-- args = the literal EXECUTE argument list for that case's prepared statement (queries.sql).
\set ON_ERROR_STOP on
DROP TABLE IF EXISTS bench_inputs;
CREATE TABLE bench_inputs (rcase text, i int, args text, note text);

-- R1 fetchStoredLegs, ordinary single-leg tx: page 1 (count=exact) and page 2 (id > last, empty: ends the read)
WITH s AS (
  SELECT tx_signature AS sig, max(id::text) AS last, row_number() OVER (ORDER BY md5(tx_signature)) - 1 AS i
  FROM trades WHERE tx_signature IN (
    SELECT tx_signature FROM trades WHERE tx_signature NOT LIKE 'SPLIT%' ORDER BY md5(tx_signature || 'r1') LIMIT 400)
  GROUP BY tx_signature HAVING count(*) = 1 ORDER BY md5(tx_signature) LIMIT 21)
INSERT INTO bench_inputs
SELECT 'R1p1', i, format('%L, %L, 1000, 0, %L, %L', sig, 'devnet', sig, 'devnet'), '1 row' FROM s
UNION ALL
SELECT 'R1p2', i, format('%L, %L, %L, 1000, 0', sig, 'devnet', last, 'devnet'), '0 rows' FROM s;

-- R1s fetchStoredLegs, 1,200-leg split order: page 1 (count, 1000 rows), page 2 (200 rows), page 3 (empty)
WITH s AS (
  SELECT tx_signature AS sig, row_number() OVER (ORDER BY tx_signature) - 1 AS i,
         (array_agg(id::text ORDER BY id))[1000] AS k1000, max(id::text) AS last
  FROM trades WHERE tx_signature LIKE 'SPLIT%' GROUP BY 1 HAVING count(*) = 1200)
INSERT INTO bench_inputs
SELECT 'R1Sp1', i, format('%L, %L, 1000, 0, %L, %L', sig, 'devnet', sig, 'devnet'), '1000 rows' FROM s
UNION ALL SELECT 'R1Sp2', i, format('%L, %L, %L, 1000, 0', sig, 'devnet', k1000), '200 rows' FROM s
UNION ALL SELECT 'R1Sp3', i, format('%L, %L, %L, 1000, 0', sig, 'devnet', last), '0 rows' FROM s;

-- R2 fetchStoredLegsMany: one 100-signature chunk of the NEWEST signatures (what a poll / webhook delivery
-- asks for), 21 consecutive chunks. Page 1 (count) + page 2 (id > last, empty).
WITH recent AS (
  SELECT tx_signature AS sig, max(created_at) AS ts FROM (
    SELECT tx_signature, created_at FROM trades WHERE tx_signature NOT LIKE 'SPLIT%' ORDER BY created_at DESC LIMIT 4000) r
  GROUP BY 1 ORDER BY ts DESC, sig LIMIT 2100),
ch AS (SELECT (row_number() OVER (ORDER BY ts DESC, sig) - 1) / 100 AS i, sig FROM recent),
agg AS (SELECT c.i, array_agg(c.sig ORDER BY c.sig) AS sigs,
          (SELECT max(t.id::text) FROM trades t WHERE t.tx_signature IN (SELECT sig FROM ch c2 WHERE c2.i = c.i)) AS last
        FROM ch c GROUP BY c.i)
INSERT INTO bench_inputs
SELECT 'R2p1', i, format('%L, %L, 1000, 0, %L, %L', sigs::text, 'devnet', sigs::text, 'devnet'), '100 sigs' FROM agg
UNION ALL
SELECT 'R2p2', i, format('%L, %L, %L, 1000, 0', sigs::text, 'devnet', last), '0 rows' FROM agg;

-- R2s fetchStoredLegsMany chunk holding one 1,200-leg split order + 99 recent sigs -> 2 full pages, so page 1 (count)
WITH s AS (SELECT tx_signature AS sig, row_number() OVER (ORDER BY tx_signature) - 1 AS i FROM trades
           WHERE tx_signature LIKE 'SPLIT%' GROUP BY 1 HAVING count(*) = 1200),
recent AS (SELECT DISTINCT tx_signature AS sig FROM (SELECT tx_signature FROM trades WHERE tx_signature NOT LIKE 'SPLIT%'
           ORDER BY created_at DESC LIMIT 99) r)
INSERT INTO bench_inputs
SELECT 'R2Sp1', s.i, format('%L, %L, 1000, 0, %L, %L', a::text, 'devnet', a::text, 'devnet'), '1 split + 99'
FROM s, LATERAL (SELECT array_agg(sig) || s.sig AS a FROM recent) x;

-- R3 fetchTraderPositionEvidence (OFFSET paging, PAGE 1000). excludeSignature = a sig not in the tuple.
CREATE TEMP TABLE tup AS SELECT trader, slab_address, asset_index, count(*) c FROM trades GROUP BY 1,2,3;
WITH med AS (SELECT * FROM tup ORDER BY c, md5(trader || slab_address || asset_index)
             OFFSET (SELECT count(*) / 2 FROM tup) LIMIT 21),
hot AS (SELECT * FROM tup WHERE trader NOT LIKE 'Whale%' ORDER BY c DESC, trader LIMIT 21)
INSERT INTO bench_inputs
SELECT 'R3med', row_number() OVER (ORDER BY md5(trader || slab_address || asset_index)) - 1,
       format('%L, %L, %s, %L, %L, 1000, 0', trader, slab_address, asset_index, 'devnet', repeat('X', 88)), c || ' rows' FROM med
UNION ALL
SELECT 'R3hot', row_number() OVER (ORDER BY c DESC, trader) - 1,
       format('%L, %L, %s, %L, %L, 1000, 0', trader, slab_address, asset_index, 'devnet', repeat('X', 88)), c || ' rows' FROM hot;
-- whale: page 1 and page 100 (OFFSET 99000); the same args are reused for every run (there is one whale)
INSERT INTO bench_inputs
SELECT 'R3whale_p1', g, format('%L, %L, %s, %L, %L, 1000, 0', trader, slab_address, asset_index, 'devnet', repeat('X', 88)), c || ' rows'
FROM tup, generate_series(0, 20) g WHERE trader LIKE 'Whale%'
UNION ALL
SELECT 'R3whale_p100', g, format('%L, %L, %s, %L, %L, 1000, 99000', trader, slab_address, asset_index, 'devnet', repeat('X', 88)), c || ' rows'
FROM tup, generate_series(0, 20) g WHERE trader LIKE 'Whale%';

SELECT rcase, count(*), min(note), max(note) FROM bench_inputs GROUP BY 1 ORDER BY 1;
