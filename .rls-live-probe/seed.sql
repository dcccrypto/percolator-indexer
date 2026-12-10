-- One realistic row per table, inserted as the owner, so UPDATE/DELETE/SELECT probes have a target.
\set ON_ERROR_STOP on
INSERT INTO markets (slab_address, mint_address, deployer, symbol, name, network, status, keeper_status)
  VALUES ('SEEDSLAB', 'SEEDMINT', 'SEEDDEPLOYER', 'SEED', 'Seed market', 'devnet', 'active', 'active');
INSERT INTO market_stats (slab_address, volume_24h, trade_count_24h, last_price, network)
  VALUES ('SEEDSLAB', 1000, 3, 1.5, 'devnet');
INSERT INTO oracle_markets (slab_address, oracle_type, pyth_feed_id) VALUES ('SEEDSLAB', 'pyth', 'feed');
INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index, is_liquidation, network, size_provenance)
  VALUES ('SEEDSLAB', 'SEEDTRADER', 'long', 10, 1.5, 0.01, 'SEEDSIG', 0, 0, false, 'devnet', 'matcher_exact');
INSERT INTO lp_vault_events (signature, ix_index, network, kind, program_id, market_slab, registry, user_wallet, collateral_atoms, lp_amount, slot)
  VALUES ('SEEDSIG', 0, 'devnet', 'deposit', 'PROG', 'SEEDSLAB', 'SEEDREG', 'SEEDLP', 1000000, 1000000, 100);
INSERT INTO lp_vault_positions (network, registry, user_wallet, market_slab, lp_shares, cost_basis_atoms, total_deposited_atoms, basis_known, event_count, updated_slot)
  VALUES ('devnet', 'SEEDREG', 'SEEDLP', 'SEEDSLAB', 1000000, 1000000, 1000000, true, 1, 100);
INSERT INTO lp_vault_sync_cursor (network, registry, signature, slot) VALUES ('devnet', 'SEEDREG', 'SEEDSIG', 100);
INSERT INTO skipped_signatures (signature, source, slab, network, error) VALUES ('SEEDSKIP', 'webhook', 'SEEDSLAB', 'devnet', 'seed');
INSERT INTO trade_indexer_cursor (network, slab_address, signature) VALUES ('devnet', 'SEEDSLAB', 'SEEDSIG');
INSERT INTO v22_events (signature, ix_index, kind, slab_address, amount, network) VALUES ('SEEDSIG', 0, 'fill_event', 'SEEDSLAB', 5, 'devnet');
INSERT INTO faucet_claims (wallet, fund_type) VALUES ('SEEDW', 'sol');
INSERT INTO devnet_mints (mainnet_ca, devnet_mint) VALUES ('SEEDCA', 'SEEDDM');
INSERT INTO devnet_airdrop_claims (wallet, mint) VALUES ('SEEDW', 'SEEDDM');
INSERT INTO auto_fund_log (wallet) VALUES ('SEEDW');
INSERT INTO market_challenges (nonce, deployer, expires_at) VALUES ('SEEDNONCE', 'SEEDDEPLOYER', now() + interval '1 hour');
