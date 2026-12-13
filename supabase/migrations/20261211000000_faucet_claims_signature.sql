-- faucet_claims.signature: the column the launch app's RC21 faucet path writes and deletes by
-- (percolator-launch feat/v22-app 39ae7afc, app/lib/faucet-rate-gate.ts recordFaucetClaimSignature /
-- releaseFaucetClaimStrict, called from app/app/api/faucet/route.ts).
--
-- 20260729150000_restore_app_tables.sql re-created faucet_claims without it. On that schema the app's
-- UPDATE ... SET signature fails (PGRST204 / 42703) and its DELETE ... WHERE signature = ... fails 42703,
-- so a pending (202) USDC claim whose mint later fails on chain is never given back: the wallet stays
-- locked out of the faucet for the full 24 h window.
--
-- Same version and the same two statements as the app repo's own
-- supabase/migrations/20261211000000_faucet_claims_signature.sql, so either repo applying it first is a
-- no-op for the other. Nullable: a row without a signature is never released by check-again.
ALTER TABLE faucet_claims ADD COLUMN IF NOT EXISTS signature TEXT;
CREATE INDEX IF NOT EXISTS idx_faucet_claims_signature ON faucet_claims(signature) WHERE signature IS NOT NULL;
