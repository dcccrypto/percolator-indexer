-- facts.sql: run on a DB built by apply.sh (ALL repo migrations). Lists the final unique indexes on trades.
\pset footer off
\pset null '<NULL>'
SELECT current_setting('server_version') AS server_version;
\echo '### unique indexes / constraints on public.trades after all migrations'
SELECT i.relname AS index, x.indisunique AS uniq, x.indisprimary AS pk, x.indnullsnotdistinct AS nulls_not_distinct,
       x.indisvalid AS valid, pg_get_expr(x.indpred, x.indrelid) AS predicate, pg_get_indexdef(x.indexrelid) AS def
  FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid
 WHERE x.indrelid = 'public.trades'::regclass AND x.indisunique ORDER BY 1;
\echo '### all indexes on trades (for completeness)'
SELECT indexname, indexdef FROM pg_indexes WHERE schemaname='public' AND tablename='trades' ORDER BY 1;
\echo '### key columns'
SELECT attname, format_type(atttypid, atttypmod) AS type, attnotnull AS not_null, pg_get_expr(d.adbin, d.adrelid) AS dflt
  FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
 WHERE attrelid='public.trades'::regclass AND attname IN ('id','tx_signature','asset_index','leg_index','network','slab_address','created_at') ORDER BY attnum;
