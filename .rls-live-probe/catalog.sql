\pset footer off
\qecho '### relations: kind, owner, RLS, forced, table-level ACL per API role'
SELECT c.relname,
       c.relkind,
       pg_get_userbyid(c.relowner) AS owner,
       c.relrowsecurity AS rls,
       c.relforcerowsecurity AS forced,
       (SELECT string_agg(o, ',') FROM unnest(c.reloptions) o) AS opts,
       (SELECT string_agg(p, '') FROM unnest(ARRAY['SELECT','INSERT','UPDATE','DELETE','TRUNCATE','REFERENCES','TRIGGER']) p
         WHERE c.relkind IN ('r','v','p') AND has_table_privilege('anon', c.oid, p)) AS anon_any,
       array_to_string(ARRAY(SELECT a.privilege_type FROM aclexplode(coalesce(c.relacl, acldefault('r', c.relowner))) a
         WHERE a.grantee = 'anon'::regrole ORDER BY 1), ',') AS anon_tbl,
       array_to_string(ARRAY(SELECT a.privilege_type FROM aclexplode(coalesce(c.relacl, acldefault('r', c.relowner))) a
         WHERE a.grantee = 'authenticated'::regrole ORDER BY 1), ',') AS auth_tbl,
       array_to_string(ARRAY(SELECT a.privilege_type FROM aclexplode(coalesce(c.relacl, acldefault('r', c.relowner))) a
         WHERE a.grantee = 'service_role'::regrole ORDER BY 1), ',') AS svc_tbl,
       array_to_string(ARRAY(SELECT a.privilege_type FROM aclexplode(coalesce(c.relacl, acldefault('r', c.relowner))) a
         WHERE a.grantee = 0 ORDER BY 1), ',') AS public_tbl
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relkind IN ('r','p','v','m','S')
ORDER BY c.relkind, c.relname;

\qecho '### column-level grants to API roles'
SELECT c.relname, a.attname, x.privilege_type, pg_get_userbyid(x.grantee) AS grantee
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
CROSS JOIN LATERAL aclexplode(a.attacl) x
WHERE n.nspname = 'public' AND x.grantee IN ('anon'::regrole, 'authenticated'::regrole, 'service_role'::regrole, 0)
ORDER BY 1, 4, 3, 2;

\qecho '### policies'
SELECT tablename, policyname, permissive, roles, cmd, qual, with_check FROM pg_policies WHERE schemaname = 'public' ORDER BY 1, 2;

\qecho '### functions in public: security definer?, owner, EXECUTE per role'
SELECT p.oid::regprocedure AS fn, p.prosecdef AS secdef, pg_get_userbyid(p.proowner) AS owner,
       p.prorettype::regtype AS returns, p.proconfig,
       has_function_privilege('anon', p.oid, 'EXECUTE') AS anon_x,
       has_function_privilege('authenticated', p.oid, 'EXECUTE') AS auth_x,
       has_function_privilege('service_role', p.oid, 'EXECUTE') AS svc_x
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE n.nspname = 'public' ORDER BY 1;

\qecho '### SECURITY DEFINER functions anywhere outside pg_catalog/information_schema'
SELECT n.nspname, p.oid::regprocedure AS fn, pg_get_userbyid(p.proowner) AS owner,
       has_function_privilege('anon', p.oid, 'EXECUTE') AS anon_x
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE p.prosecdef AND n.nspname NOT IN ('pg_catalog', 'information_schema') ORDER BY 1, 2;

\qecho '### schema privileges'
SELECT nspname, has_schema_privilege('anon', oid, 'USAGE') AS anon_usage, has_schema_privilege('anon', oid, 'CREATE') AS anon_create,
       has_schema_privilege('authenticated', oid, 'CREATE') AS auth_create
FROM pg_namespace WHERE nspname IN ('public', 'auth', 'extensions');

\qecho '### default ACL'
SELECT pg_get_userbyid(defaclrole) AS role, defaclnamespace::regnamespace AS nsp, defaclobjtype, defaclacl FROM pg_default_acl;
\qecho '### publication tables'
SELECT * FROM pg_publication_tables;
