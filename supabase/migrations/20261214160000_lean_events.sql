-- NOT APPLIED. Percolator-Lean activity that has no home in `trades` / `markets` / `lp_vault_events`: market creation parameters,
-- portfolio open/close, collateral deposits and withdrawals, insurance / buffer deposits and withdrawals, reward claims, matcher
-- binds, market wind-down / resolution, resolved-position claims, dead-leg clears, the per-fill detail (counterparty LP portfolio,
-- matcher seq, mode, requested vs executed quantity) and the insurance / reward modules' own sol_log_64_ events.
-- Source of every row: src/lean/decode.ts (the Lean Core emits no events; rows are derived from instruction data, token-balance
-- changes and pre/post account state). Apply by hand against the indexer database BEFORE the Lean programs are indexed. Until it
-- is applied the Lean recorder logs one loud error per 10 minutes and carries on (trades, markets and lp_vault_events are written
-- through their own tables and are unaffected).
CREATE TABLE IF NOT EXISTS lean_events (
  id           bigserial PRIMARY KEY,
  signature    text        NOT NULL,
  ix_index     integer     NOT NULL,                 -- top-level instruction index; -1 = read from the logs (companion modules)
  inner_index  integer     NOT NULL DEFAULT -1,      -- -1 = top-level, else the position inside the inner-instruction group (or the log line index when ix_index = -1)
  kind         text        NOT NULL CHECK (kind IN (
                 'dex_init', 'market_created', 'market_winddown', 'market_resolved',
                 'portfolio_open', 'account_close',
                 'collateral_deposit', 'collateral_withdraw',
                 'insurance_deposit', 'insurance_withdraw', 'buffer_deposit', 'buffer_withdraw',
                 'reward_claim', 'matcher_bound',
                 'fill', 'liquidation', 'dead_leg_cleared', 'resolved_claim',
                 'vault_init', 'ins_module_event', 'reward_module_event', 'risk_controller_event', 'long_tail_vault_event', 'unresolved_fill',
                 'rc_drain', 'rc_split', 'rc_topup',
                 'launcher_event', 'market_activated', 'market_unverified',
                 'relay_halt', 'relay_register', 'relay_retire', 'relay_hold_not_active', 'relay_crank')),
  slab_address text,                                 -- the Market account (no FK: an event must never fail on a missing markets row)
  actor        text,                                 -- signer / owner / depositor named by the instruction
  subject      text,                                 -- portfolio / dex / account the event is about
  amount       numeric(40,0),                        -- exact atoms (collateral) or base units (fills) when the event has ONE amount
  detail       jsonb       NOT NULL DEFAULT '{}'::jsonb,
  slot         bigint,
  block_time   timestamptz,
  network      text        NOT NULL,
  indexed_at   timestamptz NOT NULL DEFAULT now(),
  UNIQUE (signature, ix_index, inner_index, network)
);
CREATE INDEX IF NOT EXISTS lean_events_slab_time ON lean_events (slab_address, block_time DESC) WHERE slab_address IS NOT NULL;
CREATE INDEX IF NOT EXISTS lean_events_kind_time ON lean_events (kind, block_time DESC);
CREATE INDEX IF NOT EXISTS lean_events_actor ON lean_events (actor) WHERE actor IS NOT NULL;
CREATE INDEX IF NOT EXISTS lean_events_subject ON lean_events (subject) WHERE subject IS NOT NULL;

-- Server-side only: the indexer writes with the service role. No client role may read or write this table.
ALTER TABLE lean_events ENABLE ROW LEVEL SECURITY;  -- no policies: anon/authenticated get nothing
REVOKE ALL ON TABLE lean_events FROM anon, authenticated;
REVOKE ALL ON SEQUENCE lean_events_id_seq FROM anon, authenticated;
GRANT ALL ON TABLE lean_events TO service_role;
GRANT ALL ON SEQUENCE lean_events_id_seq TO service_role;
