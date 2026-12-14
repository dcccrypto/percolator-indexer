-- Every unique index / constraint on the 8 upsert tables, with predicate and NULLS NOT DISTINCT flag.
\pset footer off
SELECT c.relname AS tbl, i.relname AS idx,
       (SELECT string_agg(a.attname, ',' ORDER BY k.ord)
          FROM unnest(x.indkey) WITH ORDINALITY k(attnum, ord)
          JOIN pg_attribute a ON a.attrelid = x.indrelid AND a.attnum = k.attnum) AS cols,
       x.indisprimary AS pk, x.indnullsnotdistinct AS nnd,
       coalesce(pg_get_expr(x.indpred, x.indrelid), '-') AS predicate,
       x.indisvalid AS valid, x.indimmediate AS immediate
FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid JOIN pg_class c ON c.oid = x.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE x.indisunique AND n.nspname = 'public'
  AND c.relname IN ('trades','v22_events','trade_indexer_cursor','skipped_signatures','lp_vault_events',
                    'lp_vault_positions','lp_vault_sync_cursor','market_stats')
ORDER BY 1, 2;
SELECT 'partial unique indexes on upsert tables', count(*) FROM pg_index x JOIN pg_class c ON c.oid = x.indrelid
WHERE x.indisunique AND x.indpred IS NOT NULL
  AND c.relname IN ('trades','v22_events','trade_indexer_cursor','skipped_signatures','lp_vault_events',
                    'lp_vault_positions','lp_vault_sync_cursor','market_stats');
SELECT 'partial unique indexes anywhere in public', count(*) FROM pg_index x JOIN pg_class c ON c.oid = x.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname='public' AND x.indisunique AND x.indpred IS NOT NULL;
