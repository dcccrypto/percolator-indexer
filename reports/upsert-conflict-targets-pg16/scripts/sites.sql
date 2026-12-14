-- Each src upsert site, as the SQL PostgREST emits for it:
--   ignoreDuplicates:true -> INSERT ... ON CONFLICT (cols) DO NOTHING
--   default (merge)       -> INSERT ... ON CONFLICT (cols) DO UPDATE SET c = EXCLUDED.c (payload cols)
-- Every site: same row twice (second must be a no-op / update, never an error), then the row count.
-- Run with ON_ERROR_STOP off and VERBOSITY verbose so each error prints its SQLSTATE.
\set VERBOSITY verbose
\pset footer off

INSERT INTO markets (slab_address, mint_address, deployer) SELECT s, 'MINT', 'DEP' FROM unnest(ARRAY['SLAB1','SLABN2','SLABN3','SLABN4']) s;

\echo === S1 insertTradeRow.ts:216 trades (tx_signature,asset_index,leg_index) DO NOTHING
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLAB1','TRADER1','long',1,100,0,'SIG1','devnet',0,0)
ON CONFLICT (tx_signature,asset_index,leg_index) DO NOTHING RETURNING tx_signature, asset_index, leg_index;
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLAB1','TRADER1','long',1,100,0,'SIG1','devnet',0,0)
ON CONFLICT (tx_signature,asset_index,leg_index) DO NOTHING RETURNING tx_signature, asset_index, leg_index;
SELECT 'S1 rows', count(*) FROM trades WHERE tx_signature='SIG1';

\echo === S2 insertV22Events.ts:76 v22_events (signature,ix_index,inner_index,network) DO NOTHING
INSERT INTO v22_events (signature, slot, ix_index, inner_index, kind, slab_address, detail, network)
VALUES ('SIG2',1,0,-1,'fill_event','SLAB1','{}','devnet')
ON CONFLICT (signature,ix_index,inner_index,network) DO NOTHING RETURNING signature;
INSERT INTO v22_events (signature, slot, ix_index, inner_index, kind, slab_address, detail, network)
VALUES ('SIG2',1,0,-1,'fill_event','SLAB1','{}','devnet')
ON CONFLICT (signature,ix_index,inner_index,network) DO NOTHING RETURNING signature;
SELECT 'S2 rows', count(*) FROM v22_events WHERE signature='SIG2';

\echo === S3 tradeCursor.ts:58 trade_indexer_cursor (network,slab_address) DO UPDATE
INSERT INTO trade_indexer_cursor (network, slab_address, signature, updated_at)
VALUES ('devnet','SLAB1','SIG3a',now())
ON CONFLICT (network,slab_address) DO UPDATE SET network=EXCLUDED.network, slab_address=EXCLUDED.slab_address, signature=EXCLUDED.signature, updated_at=EXCLUDED.updated_at RETURNING signature;
INSERT INTO trade_indexer_cursor (network, slab_address, signature, updated_at)
VALUES ('devnet','SLAB1','SIG3b',now())
ON CONFLICT (network,slab_address) DO UPDATE SET network=EXCLUDED.network, slab_address=EXCLUDED.slab_address, signature=EXCLUDED.signature, updated_at=EXCLUDED.updated_at RETURNING signature;
SELECT 'S3 rows', count(*), max(signature) FROM trade_indexer_cursor WHERE slab_address='SLAB1';

\echo === S4 skippedSignatures.ts:98 skipped_signatures (signature,source) DO NOTHING
INSERT INTO skipped_signatures (signature, source, slab, network, error)
VALUES ('SIG4','poll','SLAB1','devnet','e')
ON CONFLICT (signature,source) DO NOTHING RETURNING signature;
INSERT INTO skipped_signatures (signature, source, slab, network, error)
VALUES ('SIG4','poll','SLAB1','devnet','e')
ON CONFLICT (signature,source) DO NOTHING RETURNING signature;
SELECT 'S4 rows', count(*) FROM skipped_signatures WHERE signature='SIG4';

\echo === S5 lpVault/store.ts:306 lp_vault_events (signature,ix_index) DO NOTHING
INSERT INTO lp_vault_events (signature, ix_index, network, kind, program_id, registry, user_wallet, collateral_atoms, slot)
VALUES ('SIG5',0,'devnet','deposit','PROG','REG1','USER1',10,1)
ON CONFLICT (signature,ix_index) DO NOTHING RETURNING signature;
INSERT INTO lp_vault_events (signature, ix_index, network, kind, program_id, registry, user_wallet, collateral_atoms, slot)
VALUES ('SIG5',0,'devnet','deposit','PROG','REG1','USER1',10,1)
ON CONFLICT (signature,ix_index) DO NOTHING RETURNING signature;
SELECT 'S5 rows', count(*) FROM lp_vault_events WHERE signature='SIG5';

\echo === S6 lpVault/store.ts:353 lp_vault_positions (network,registry,user_wallet) DO UPDATE (single)
INSERT INTO lp_vault_positions (network, registry, user_wallet, lp_shares, updated_at)
VALUES ('devnet','REG1','USER1',1,now())
ON CONFLICT (network,registry,user_wallet) DO UPDATE SET lp_shares=EXCLUDED.lp_shares, updated_at=EXCLUDED.updated_at RETURNING lp_shares;
INSERT INTO lp_vault_positions (network, registry, user_wallet, lp_shares, updated_at)
VALUES ('devnet','REG1','USER1',2,now())
ON CONFLICT (network,registry,user_wallet) DO UPDATE SET lp_shares=EXCLUDED.lp_shares, updated_at=EXCLUDED.updated_at RETURNING lp_shares;
SELECT 'S6 rows', count(*), max(lp_shares) FROM lp_vault_positions WHERE user_wallet='USER1';

\echo === S7 lpVault/store.ts:458 lp_vault_positions (network,registry,user_wallet) DO UPDATE (batch)
INSERT INTO lp_vault_positions (network, registry, user_wallet, lp_shares, updated_at)
VALUES ('devnet','REG1','USER2',1,now()), ('devnet','REG1','USER3',1,now())
ON CONFLICT (network,registry,user_wallet) DO UPDATE SET lp_shares=EXCLUDED.lp_shares, updated_at=EXCLUDED.updated_at RETURNING user_wallet, lp_shares;
INSERT INTO lp_vault_positions (network, registry, user_wallet, lp_shares, updated_at)
VALUES ('devnet','REG1','USER2',5,now()), ('devnet','REG1','USER3',5,now())
ON CONFLICT (network,registry,user_wallet) DO UPDATE SET lp_shares=EXCLUDED.lp_shares, updated_at=EXCLUDED.updated_at RETURNING user_wallet, lp_shares;
SELECT 'S7 rows', count(*), max(lp_shares) FROM lp_vault_positions WHERE user_wallet IN ('USER2','USER3');

\echo === S8 lpVault/store.ts:482 lp_vault_sync_cursor (network,registry) DO UPDATE
INSERT INTO lp_vault_sync_cursor (network, registry, signature, slot, updated_at)
VALUES ('devnet','REG1','SIG8a',1,now())
ON CONFLICT (network,registry) DO UPDATE SET signature=EXCLUDED.signature, slot=EXCLUDED.slot, updated_at=EXCLUDED.updated_at RETURNING signature;
INSERT INTO lp_vault_sync_cursor (network, registry, signature, slot, updated_at)
VALUES ('devnet','REG1','SIG8b',2,now())
ON CONFLICT (network,registry) DO UPDATE SET signature=EXCLUDED.signature, slot=EXCLUDED.slot, updated_at=EXCLUDED.updated_at RETURNING signature;
SELECT 'S8 rows', count(*), max(signature) FROM lp_vault_sync_cursor WHERE registry='REG1';

\echo === S9 StatsCollector.ts:653 market_stats (slab_address) DO UPDATE (extra site, not in goal list)
INSERT INTO market_stats (slab_address, volume_24h, trade_count_24h, network, updated_at)
VALUES ('SLAB1',1,1,'devnet',now())
ON CONFLICT (slab_address) DO UPDATE SET volume_24h=EXCLUDED.volume_24h, trade_count_24h=EXCLUDED.trade_count_24h, network=EXCLUDED.network, updated_at=EXCLUDED.updated_at RETURNING volume_24h;
INSERT INTO market_stats (slab_address, volume_24h, trade_count_24h, network, updated_at)
VALUES ('SLAB1',2,2,'devnet',now())
ON CONFLICT (slab_address) DO UPDATE SET volume_24h=EXCLUDED.volume_24h, trade_count_24h=EXCLUDED.trade_count_24h, network=EXCLUDED.network, updated_at=EXCLUDED.updated_at RETURNING volume_24h;
SELECT 'S9 rows', count(*), max(volume_24h) FROM market_stats WHERE slab_address='SLAB1';

\echo === N1 trades same trade twice, leg_index NULL (ON CONFLICT DO NOTHING)
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLAB1','TRADER1','long',1,100,0,'SIGN1','devnet',0,NULL)
ON CONFLICT (tx_signature,asset_index,leg_index) DO NOTHING RETURNING tx_signature;
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLAB1','TRADER1','long',1,100,0,'SIGN1','devnet',0,NULL)
ON CONFLICT (tx_signature,asset_index,leg_index) DO NOTHING RETURNING tx_signature;
SELECT 'N1 rows', count(*) FROM trades WHERE tx_signature='SIGN1';

\echo === N2 trades same trade twice, tx_signature NULL (ON CONFLICT DO NOTHING)
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLABN2','TRADER1','long',1,100,0,NULL,'devnet',0,0)
ON CONFLICT (tx_signature,asset_index,leg_index) DO NOTHING RETURNING slab_address;
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLABN2','TRADER1','long',1,100,0,NULL,'devnet',0,0)
ON CONFLICT (tx_signature,asset_index,leg_index) DO NOTHING RETURNING slab_address;
SELECT 'N2 rows', count(*) FROM trades WHERE slab_address='SLABN2';

\echo === N3 tx_signature NULL, different trade (other slab/trader) same asset/leg: NULLS NOT DISTINCT collapses it
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLABN3','TRADER2','short',7,200,0,NULL,'devnet',0,0)
ON CONFLICT (tx_signature,asset_index,leg_index) DO NOTHING RETURNING slab_address;
SELECT 'N3 rows', count(*) FROM trades WHERE slab_address='SLABN3';

\echo === N4 tx_signature NULL twice, plain INSERT (no ON CONFLICT)
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLABN4','TRADER1','long',1,100,0,NULL,'devnet',1,0);
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLABN4','TRADER1','long',1,100,0,NULL,'devnet',1,0);
SELECT 'N4 rows', count(*) FROM trades WHERE slab_address='SLABN4';

\echo === C1 negative control: wrong target (tx_signature,leg_index) on trades
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, network, asset_index, leg_index)
VALUES ('SLAB1','TRADER1','long',1,100,0,'SIGC1','devnet',0,0)
ON CONFLICT (tx_signature,leg_index) DO NOTHING;

\echo === C2 negative control: v22_events target without network
INSERT INTO v22_events (signature, slot, ix_index, inner_index, kind, slab_address, detail, network)
VALUES ('SIGC2',1,0,-1,'fill_event','SLAB1','{}','devnet')
ON CONFLICT (signature,ix_index,inner_index) DO NOTHING;

\echo === C3 counterfactual: the goal-stated NULLS DISTINCT assumption (index as of 20260726181000) on a copy
CREATE TEMP TABLE t_nd (tx_signature text, asset_index int NOT NULL, leg_index smallint NOT NULL);
CREATE UNIQUE INDEX ON t_nd (tx_signature, asset_index, leg_index);
INSERT INTO t_nd VALUES (NULL,0,0) ON CONFLICT (tx_signature,asset_index,leg_index) DO NOTHING;
INSERT INTO t_nd VALUES (NULL,0,0) ON CONFLICT (tx_signature,asset_index,leg_index) DO NOTHING;
SELECT 'C3 rows (NULLS DISTINCT)', count(*) FROM t_nd;
