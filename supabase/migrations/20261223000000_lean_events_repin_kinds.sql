-- NOT APPLIED. Adds the lean_events kinds of the Core repin: the vault's own log events and instructions with an unknown opcode.
-- Apply by hand after 20261214160000_lean_events.sql. Until then the recorder drops only rows of these two kinds, with a loud error.
ALTER TABLE lean_events DROP CONSTRAINT IF EXISTS lean_events_kind_check;
ALTER TABLE lean_events ADD CONSTRAINT lean_events_kind_check CHECK (kind IN (
                 'dex_init', 'market_created', 'market_winddown', 'market_resolved',
                 'portfolio_open', 'account_close',
                 'collateral_deposit', 'collateral_withdraw',
                 'insurance_deposit', 'insurance_withdraw', 'buffer_deposit', 'buffer_withdraw',
                 'reward_claim', 'matcher_bound',
                 'fill', 'liquidation', 'dead_leg_cleared', 'resolved_claim',
                 'vault_init', 'ins_module_event', 'reward_module_event', 'risk_controller_event', 'long_tail_vault_event', 'unresolved_fill',
                 'rc_drain', 'rc_split', 'rc_topup',
                 'launcher_event', 'market_activated', 'market_unverified',
                 'relay_halt', 'relay_register', 'relay_retire', 'relay_hold_not_active', 'relay_crank',
                 'vault_module_event', 'unknown_instruction'));
