-- Mixed price_lot_exp fixture (J-20261213). psql -v scen=transition|interleaved
--
-- M6 = lot_exp 6 market (10^6 tokens per lot). trades.size = engine Q in LOTS at 1e6 (indexer lotScale.ts:34),
-- so size 1_000_000 = 1 lot. Ground truth per fill i: per-token price p_i = (2 + 0.1 i) * 1e-6 USD,
-- per-lot price = 2 + 0.1 i, true notional = |size|/1e6 * (2 + 0.1 i).
--   legacy rows (price_lot_exp NULL) store the per-LOT price   (indexer before 20261120)
--   current rows (price_lot_exp 0)   store the per-TOKEN price (indexer since 20261120, webhook.ts:1185)
-- trader A holds every legacy row, trader B every current row (same sizes), so a unit error flips ranking.
--
-- scen=transition  (what the real DB looks like): i=0 NULL 30 h ago (outside 24 h), i=1..6 NULL 20..15 h ago,
--                  i=7..12 ple 0 6..1 h ago. Newest row = ple 0.
-- scen=interleaved (worst case for "last price"): same rows, but i odd = NULL, i even = 0 and the newest
--                  (i=12) is forced NULL. Only reachable if an old indexer binary or a replay writes after a new one.
--
-- M0 = lot_exp 0 control (per lot == per token): 2 NULL + 2 ple-0 rows at $150, trader C. Error must be 0.
BEGIN;
TRUNCATE trades, market_stats CASCADE;
DELETE FROM markets WHERE slab_address IN ('PLXMixLot6Mkt111111111111111111111111111111', 'PLXMixLot0Ctl111111111111111111111111111111');
INSERT INTO markets (slab_address, mint_address, deployer, symbol, name, network) VALUES
 ('PLXMixLot6Mkt111111111111111111111111111111', 'PLXMixMint6111111111111111111111111111111111', 'PLXDeployer111111111111111111111111111111111', 'LOT6', 'Lot-exp 6 mixed', 'devnet'),
 ('PLXMixLot0Ctl111111111111111111111111111111', 'PLXMixMint0111111111111111111111111111111111', 'PLXDeployer111111111111111111111111111111111', 'LOT0', 'Lot-exp 0 control', 'devnet');

WITH g AS (
  SELECT i,
         CASE WHEN :'scen' = 'transition' THEN (i <= 6)
              ELSE (i % 2 = 1 OR i = 12 OR i = 0) END AS legacy,
         CASE WHEN i = 0 THEN now() - interval '30 hours'
              WHEN :'scen' = 'transition' AND i <= 6 THEN now() - make_interval(hours => 21 - i)
              WHEN :'scen' = 'transition' THEN now() - make_interval(hours => 13 - i)
              ELSE now() - make_interval(hours => 13 - i) END AS ts,
         (i * 500000)::numeric AS size_q,
         (2 + 0.1 * i)::numeric AS per_lot
  FROM generate_series(0, 12) AS i
)
INSERT INTO trades (id, slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index,
                    is_liquidation, size_provenance, network, created_at, price_lot_exp)
SELECT ('00000000-0000-0000-0006-' || lpad(i::text, 12, '0'))::uuid,
       'PLXMixLot6Mkt111111111111111111111111111111',
       CASE WHEN legacy THEN 'PLXTraderA111111111111111111111111111111111' ELSE 'PLXTraderB111111111111111111111111111111111' END,
       CASE WHEN i % 2 = 0 THEN 'long' ELSE 'short' END,
       GREATEST(size_q, 250000),
       CASE WHEN legacy THEN per_lot ELSE per_lot / 1000000 END,
       0, 'sig6_' || i, 0, 0, false, 'matcher_exact', 'devnet', ts,
       CASE WHEN legacy THEN NULL ELSE 0 END
FROM g;

INSERT INTO trades (id, slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index,
                    is_liquidation, size_provenance, network, created_at, price_lot_exp)
SELECT ('00000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid,
       'PLXMixLot0Ctl111111111111111111111111111111', 'PLXTraderC111111111111111111111111111111111',
       'long', 1000000, 150, 0, 'sig0_' || i, 0, 0, false, 'matcher_exact', 'devnet',
       now() - make_interval(hours => 10 - i), CASE WHEN i <= 2 THEN NULL ELSE 0 END
FROM generate_series(1, 4) AS i;
COMMIT;

SELECT slab_address, trader, side, size, price, price_lot_exp, created_at FROM trades ORDER BY slab_address, created_at;
