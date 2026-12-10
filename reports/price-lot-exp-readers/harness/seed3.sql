-- One devnet market with lot_exp 6 (lot_exp lives on chain; the indexer DB has no lot_exp column).
-- Ground truth: per-token price $0.000002 = $2 per lot (10^6 tokens). size is engine Q in LOTS at
-- POS_SCALE 1e6 (indexer lotScale.perLotPrice doc + computeFeeUsd: notional = size/1e6 x per-LOT price),
-- so size 1_000_000 = 1 lot = 10^6 tokens and each fill's true notional is $2.00.
-- Three fills, same trader, same minute, one per price_lot_exp state:
--   L  NULL : legacy row, price per LOT  = 2          (what the indexer wrote before it knew lot_exp)
--   T  0    : current row, price per TOKEN = 0.000002 (every row the indexer writes today)
--   E  6    : explicit per-lot row, price = 2         (schema allows it; no writer today)
BEGIN;
TRUNCATE trades, market_stats CASCADE;
DELETE FROM markets WHERE slab_address = 'PLXLot6Market1111111111111111111111111111111';
INSERT INTO markets (slab_address, mint_address, deployer, symbol, name, network)
VALUES ('PLXLot6Market1111111111111111111111111111111', 'PLXMint11111111111111111111111111111111111', 'PLXDeployer111111111111111111111111111111111', 'LOT6', 'Lot-exp 6 test', 'devnet');
INSERT INTO trades (id, slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index,
                    is_liquidation, size_provenance, network, created_at, price_lot_exp) VALUES
 ('00000000-0000-0000-0000-0000000000a1', 'PLXLot6Market1111111111111111111111111111111', 'PLXTrader1111111111111111111111111111111111', 'long',  1000000, 2,        0, 'sigL', 0, 0, false, 'matcher_exact', 'devnet', date_trunc('minute', now()) - interval '3 min' + interval '10 s', NULL),
 ('00000000-0000-0000-0000-0000000000a2', 'PLXLot6Market1111111111111111111111111111111', 'PLXTrader1111111111111111111111111111111111', 'short', 1000000, 0.000002, 0, 'sigT', 0, 0, false, 'matcher_exact', 'devnet', date_trunc('minute', now()) - interval '3 min' + interval '20 s', 0),
 ('00000000-0000-0000-0000-0000000000a3', 'PLXLot6Market1111111111111111111111111111111', 'PLXTrader1111111111111111111111111111111111', 'long',  1000000, 2,        0, 'sigE', 0, 0, false, 'matcher_exact', 'devnet', date_trunc('minute', now()) - interval '3 min' + interval '30 s', 6);
COMMIT;
SELECT id, side, size, price, price_lot_exp, created_at FROM trades ORDER BY created_at;
