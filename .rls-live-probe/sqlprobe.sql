-- Raw-SQL probe (SET ROLE inside a subtransaction that ALWAYS rolls back).
-- Every public table/view/matview x {anon, authenticated} x {SELECT, INSERT, UPDATE, DELETE, TRUNCATE},
-- per-column SELECT/UPDATE/INSERT, and EXECUTE of every public function with NULL args.
-- Output (unaligned, '|'): kind|object|column|role|verb|result
--   ALLOWED rows=N      statement ran (N rows read/affected; RLS may make N=0)
--   DENIED <msg>        42501 (grant or RLS WITH CHECK refusal; msg tells which)
--   PASSED-PRIV <code>  privilege check passed, statement then failed on something else (NOT NULL, trigger ...)
\set ON_ERROR_STOP on
\pset footer off
\pset tuples_only on
\pset format unaligned
\pset fieldsep '|'
DROP SCHEMA IF EXISTS probe CASCADE;
CREATE SCHEMA probe;
REVOKE ALL ON SCHEMA probe FROM PUBLIC;
CREATE FUNCTION probe.try(r text, stmt text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE n bigint; msg text; st text;
BEGIN
  BEGIN
    PERFORM set_config('role', r, true);
    PERFORM set_config('request.jwt.claims', json_build_object('role', r)::text, true);
    EXECUTE stmt;
    GET DIAGNOSTICS n = ROW_COUNT;
    RAISE EXCEPTION USING ERRCODE = 'P0099', MESSAGE = 'rows=' || n;
  EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT, st = RETURNED_SQLSTATE;
    IF current_user <> 'postgres' THEN RAISE EXCEPTION 'role leaked: %', current_user; END IF;
    RETURN CASE WHEN st = 'P0099' THEN 'ALLOWED ' || msg
                WHEN st = '42501' THEN 'DENIED ' || msg
                ELSE 'PASSED-PRIV ' || st || ' ' || left(msg, 90) END;
  END;
END $$;

WITH rel AS (
  SELECT c.oid, c.relname, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = 'public' AND c.relkind IN ('r','v','p','m')
), roles AS (SELECT unnest(ARRAY['anon','authenticated']) ro),
tbl AS (
  SELECT relkind::text k, relname, '*' col, ro, verb, CASE verb
    WHEN 'SELECT'   THEN format('SELECT * FROM public.%I', relname)
    WHEN 'INSERT'   THEN format('INSERT INTO public.%I DEFAULT VALUES', relname)
    WHEN 'UPDATE'   THEN format('UPDATE public.%I SET %I = %I', relname,
                          (SELECT a.attname FROM pg_attribute a WHERE a.attrelid = rel.oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum LIMIT 1),
                          (SELECT a.attname FROM pg_attribute a WHERE a.attrelid = rel.oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum LIMIT 1))
    WHEN 'DELETE'   THEN format('DELETE FROM public.%I', relname)
    WHEN 'TRUNCATE' THEN format('TRUNCATE public.%I CASCADE', relname) END stmt
  FROM rel, roles, unnest(ARRAY['SELECT','INSERT','UPDATE','DELETE','TRUNCATE']) verb
), col AS (
  SELECT relkind::text k, relname, a.attname::text col, ro, verb, CASE verb
    WHEN 'SELECT' THEN format('SELECT %I FROM public.%I', a.attname, relname)
    WHEN 'UPDATE' THEN format('UPDATE public.%I SET %I = %I', relname, a.attname, a.attname)
    WHEN 'INSERT' THEN format('INSERT INTO public.%I (%I) VALUES (DEFAULT)', relname, a.attname) END stmt
  FROM rel JOIN pg_attribute a ON a.attrelid = rel.oid AND a.attnum > 0 AND NOT a.attisdropped, roles,
       unnest(ARRAY['SELECT','INSERT','UPDATE']) verb
  WHERE a.attgenerated = '' OR verb = 'SELECT'
), fn AS (
  SELECT 'f' k, p.oid::regprocedure::text relname, '-' col, ro, 'EXECUTE' verb,
         format('SELECT %s(%s)', p.oid::regproc,
           coalesce((SELECT string_agg('NULL::' || t::regtype::text, ',') FROM unnest(p.proargtypes::oid[]) t), '')) stmt
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace, roles WHERE n.nspname = 'public'
)
SELECT k, relname, col, ro, verb, probe.try(ro, stmt)
FROM (SELECT * FROM tbl UNION ALL SELECT * FROM col UNION ALL SELECT * FROM fn) x
ORDER BY 1, 2, col = '*' DESC, 3, 4, 5;
DROP SCHEMA probe CASCADE;
