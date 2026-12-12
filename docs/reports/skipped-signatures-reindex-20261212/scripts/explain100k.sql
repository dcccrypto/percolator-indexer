-- explain100k.sql: pending-list query on 100k rows of skipped_signatures (table + index exactly as migrated).
-- :pend = fraction of rows still pending (reindexed_at IS NULL). 1.0 = today's reality (no code sets reindexed_at).
\set ON_ERROR_STOP 1
TRUNCATE skipped_signatures RESTART IDENTITY;
INSERT INTO skipped_signatures (signature, source, slab, network, error, skipped_at, reindexed_at)
SELECT md5(g::text) || md5((g * 7)::text) || substr(md5((g * 13)::text), 1, 24),
       (ARRAY['trade-indexer','trade-indexer','trade-indexer','lp-vault','creator-lookup','v22-events'])[1 + g % 6],
       'Slab' || (g % 71), 'devnet', 'getParsedTransactions returned null 3+ polls',
       now() - (g || ' seconds')::interval,
       CASE WHEN random() < :pend THEN NULL ELSE now() END
FROM generate_series(1, 100000) g;
ANALYZE skipped_signatures;
SELECT count(*) AS total, count(*) FILTER (WHERE reindexed_at IS NULL) AS pending,
       pg_size_pretty(pg_relation_size('skipped_signatures')) AS heap,
       pg_size_pretty(pg_relation_size('skipped_signatures_pending')) AS pending_idx,
       pg_size_pretty(pg_relation_size('skipped_signatures_signature_source_key')) AS uniq_idx
FROM skipped_signatures;
\echo '--- Q1 oldest 100 pending (operator re-index list)'
EXPLAIN (ANALYZE, BUFFERS, COSTS) SELECT signature, source, slab, error, skipped_at FROM skipped_signatures WHERE reindexed_at IS NULL ORDER BY skipped_at LIMIT 100;
\echo '--- Q2 pending count (alert)'
EXPLAIN (ANALYZE, BUFFERS, COSTS) SELECT count(*) FROM skipped_signatures WHERE reindexed_at IS NULL;
\echo '--- Q3 all pending, oldest first (full re-index pass)'
EXPLAIN (ANALYZE, BUFFERS, COSTS) SELECT signature, source, slab FROM skipped_signatures WHERE reindexed_at IS NULL ORDER BY skipped_at;
\echo '--- Q4 pending for one source, oldest 100'
EXPLAIN (ANALYZE, BUFFERS, COSTS) SELECT signature, slab FROM skipped_signatures WHERE reindexed_at IS NULL AND source = 'trade-indexer' ORDER BY skipped_at LIMIT 100;
\echo '--- Q5 mark one re-indexed (by unique key)'
EXPLAIN (ANALYZE, BUFFERS, COSTS) UPDATE skipped_signatures SET reindexed_at = now() WHERE signature = md5('500') || md5('3500') || substr(md5('6500'),1,24) AND source = 'trade-indexer';
