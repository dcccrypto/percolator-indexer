-- Replay of src/lib/skippedSignatures.ts:95-100 upsert shape:
--   .upsert({signature, source, slab, network, error}, { onConflict: "signature,source", ignoreDuplicates: true })
-- PostgREST renders this as INSERT ... ON CONFLICT (signature, source) DO NOTHING.
\set ON_ERROR_STOP on
\pset footer off
TRUNCATE skipped_signatures RESTART IDENTITY;
SET ROLE service_role;

\echo '== CASE A: same signature skipped by two sources (trade-indexer, then v22-events)'
INSERT INTO skipped_signatures (signature, source, slab, network, error)
VALUES ('SIG_A', 'trade-indexer', 'SLAB1', 'devnet', 'A1: TradeCpi lot_exp unreadable')
ON CONFLICT (signature, source) DO NOTHING;
INSERT INTO skipped_signatures (signature, source, slab, network, error)
VALUES ('SIG_A', 'v22-events', 'SLAB1', 'devnet', 'A2: v22_events write failed')
ON CONFLICT (signature, source) DO NOTHING;
SELECT id, signature, source, error, reindexed_at FROM skipped_signatures WHERE signature='SIG_A' ORDER BY id;

\echo '== CASE B: same (signature, source) skipped again after a restart (in-process dedupe Set is empty)'
INSERT INTO skipped_signatures (signature, source, slab, network, error)
VALUES ('SIG_B', 'trade-indexer', 'SLAB1', 'devnet', 'B1: getTransaction returned null')
ON CONFLICT (signature, source) DO NOTHING;
SELECT skipped_at AS b_first_at FROM skipped_signatures WHERE signature='SIG_B' \gset
SELECT pg_sleep(0.05);
INSERT INTO skipped_signatures (signature, source, slab, network, error)
VALUES ('SIG_B', 'trade-indexer', 'SLAB2', 'mainnet', 'B2: different error after restart')
ON CONFLICT (signature, source) DO NOTHING;
SELECT id, signature, source, slab, network, error, skipped_at = :'b_first_at'::timestamptz AS skipped_at_unchanged
FROM skipped_signatures WHERE signature='SIG_B';

\echo '== CASE B2: duplicate key inside ONE batch (LpVaultIndexer/autoMarketFields send arrays)'
INSERT INTO skipped_signatures (signature, source, slab, network, error)
VALUES ('SIG_B2', 'lp-vault', 'REG', 'devnet', 'first in batch'),
       ('SIG_B2', 'lp-vault', 'REG', 'devnet', 'second in batch')
ON CONFLICT (signature, source) DO NOTHING;
SELECT signature, source, error FROM skipped_signatures WHERE signature='SIG_B2';

\echo '== CASE C: re-skip after an operator marks it reindexed'
INSERT INTO skipped_signatures (signature, source, slab, network, error)
VALUES ('SIG_C', 'trade-indexer', 'SLAB1', 'devnet', 'C1: original error')
ON CONFLICT (signature, source) DO NOTHING;
RESET ROLE;  -- the "operator" (no code sets reindexed_at; this is the hand step the migration describes)
UPDATE skipped_signatures SET reindexed_at = '2026-12-14 10:00:00+00' WHERE signature='SIG_C';
SET ROLE service_role;
\echo 'pending before re-skip:'
SELECT count(*) AS pending_sig_c FROM skipped_signatures WHERE reindexed_at IS NULL AND signature='SIG_C';
INSERT INTO skipped_signatures (signature, source, slab, network, error)
VALUES ('SIG_C', 'trade-indexer', 'SLAB1', 'devnet', 'C2: re-index attempt failed again')
ON CONFLICT (signature, source) DO NOTHING;
\echo 'after re-skip:'
SELECT id, signature, error, skipped_at, reindexed_at FROM skipped_signatures WHERE signature='SIG_C';
SELECT count(*) AS pending_sig_c FROM skipped_signatures WHERE reindexed_at IS NULL AND signature='SIG_C';

\echo '== Operator pending query (the only "reader" there is: the partial index, no code uses it)'
RESET ROLE;
EXPLAIN (COSTS OFF) SELECT signature, source FROM skipped_signatures WHERE reindexed_at IS NULL ORDER BY skipped_at LIMIT 100;
SELECT signature, source, error FROM skipped_signatures WHERE reindexed_at IS NULL ORDER BY id;
\echo '== Client roles'
SET ROLE anon;
SELECT count(*) FROM skipped_signatures;
