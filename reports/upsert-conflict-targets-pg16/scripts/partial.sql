-- Counterfactual: trades index as the v17 baseline created it (partial), S1 SQL as PostgREST emits it. Rolled back.
\set VERBOSITY verbose
BEGIN;
DROP INDEX uq_trades_sig_asset_leg;
CREATE UNIQUE INDEX uq_trades_sig_asset_leg ON trades(tx_signature, asset_index, leg_index) WHERE tx_signature IS NOT NULL;
SAVEPOINT a;
\echo === P1 S1 SQL vs baseline partial index (PostgREST cannot add the WHERE)
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLAB1','TRADER1','long',1,100,0,'SIGP1','devnet',0,0)
ON CONFLICT (tx_signature,asset_index,leg_index) DO NOTHING;
ROLLBACK TO a;
\echo === P2 same with matching predicate (what Postgres would need)
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLAB1','TRADER1','long',1,100,0,'SIGP1','devnet',0,0)
ON CONFLICT (tx_signature,asset_index,leg_index) WHERE tx_signature IS NOT NULL DO NOTHING;
ROLLBACK;
\echo === P3 after rollback: live index is non-partial again
SELECT indexrelid::regclass, pg_get_expr(indpred, indrelid) AS predicate, indnullsnotdistinct FROM pg_index WHERE indexrelid = 'uq_trades_sig_asset_leg'::regclass;
