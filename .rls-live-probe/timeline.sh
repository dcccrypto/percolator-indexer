#!/bin/bash
# timeline.sh : apply the migrations one file at a time into a fresh Supabase-ACL DB (rls_tl) and after each file
# record every client-role privilege that could change data or reach code: table/view I/U/D/T (incl. any column-level
# I/U), sequence USAGE/UPDATE, function EXECUTE (non-trigger), and SECURITY DEFINER / views without security_invoker.
# Answers "what would a browser key get if the hosted project stopped at file X".  Needs setup.sh to have run.
set -u
H=$(cd "$(dirname "$0")" && pwd)
D=${RLP_D:-/tmp/idx-rlslive-20261210}
P="$H/psql"
"$P" -q -d postgres -c "DROP DATABASE IF EXISTS rls_tl WITH (FORCE)" -c "CREATE DATABASE rls_tl" >/dev/null || exit 1
"$P" -q -d rls_tl -v ON_ERROR_STOP=1 -v DBNAME=rls_tl -f "$D/stub-supa.sql" >/dev/null || exit 1
for f in $(ls "$D"/repo/supabase/migrations/*.sql | sort) $(ls "$D"/repo/migrations/*.sql | sort); do
  TX=--single-transaction; grep -q CONCURRENTLY "$f" && TX=
  "$P" -q -d rls_tl -v ON_ERROR_STOP=1 $TX -f "$f" >/dev/null 2>&1 || { echo "FAIL $(basename "$f")"; exit 1; }
  printf '%s\t' "$(basename "$f")"
  "$P" -d rls_tl -At -F' ' -c "
  WITH r AS (SELECT unnest(ARRAY['anon','authenticated']) ro),
  rel AS (SELECT c.oid, c.relname, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
          WHERE n.nspname='public' AND c.relkind IN ('r','v','p','m','S')),
  t AS (
    SELECT ro||':'||relname||':'||v AS g FROM rel, r, unnest(ARRAY['INSERT','UPDATE','DELETE','TRUNCATE']) v
     WHERE relkind<>'S' AND has_table_privilege(ro, oid, v)
       AND NOT (relkind='v' AND v IN ('INSERT','UPDATE','DELETE') AND NOT pg_relation_is_updatable(oid::regclass, true) & (CASE v WHEN 'INSERT' THEN 8 WHEN 'UPDATE' THEN 4 ELSE 16 END) > 0)
       AND NOT (relkind='v' AND v='TRUNCATE')
    UNION ALL
    SELECT ro||':'||relname||'.'||a.attname||':col'||v FROM rel JOIN pg_attribute a ON a.attrelid=rel.oid AND a.attnum>0 AND NOT a.attisdropped, r,
           unnest(ARRAY['INSERT','UPDATE']) v
     WHERE relkind='r' AND NOT has_table_privilege(ro, rel.oid, v) AND has_column_privilege(ro, rel.oid, a.attnum, v)
    UNION ALL
    SELECT ro||':'||relname||':seq' FROM rel, r WHERE relkind='S' AND has_sequence_privilege(ro, oid, 'USAGE,UPDATE')
    UNION ALL
    SELECT ro||':'||p.oid::regprocedure||':exec' FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace, r
     WHERE n.nspname='public' AND p.prorettype<>'trigger'::regtype AND has_function_privilege(ro, p.oid, 'EXECUTE')
    UNION ALL
    SELECT 'secdef:'||p.oid::regprocedure FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE p.prosecdef AND n.nspname NOT IN ('pg_catalog','information_schema')
    UNION ALL
    SELECT 'view-no-invoker:'||relname FROM rel WHERE relkind='v' AND NOT coalesce((SELECT bool_or(o IN ('security_invoker=on','security_invoker=true')) FROM pg_class c, unnest(c.reloptions) o WHERE c.oid=rel.oid), false)
    UNION ALL
    SELECT 'anon-read:'||relname FROM rel WHERE relkind IN ('r','v') AND relname IN ('lp_vault_positions','lp_vault_events','v22_events','skipped_signatures','trade_indexer_cursor','lp_vault_sync_cursor','faucet_claims','devnet_airdrop_claims','auto_fund_log','market_challenges','devnet_mints')
       AND has_any_column_privilege('anon', oid, 'SELECT')
  ) SELECT count(*) || ' ' || coalesce(string_agg(g, ' ' ORDER BY g), '') FROM t"
done
