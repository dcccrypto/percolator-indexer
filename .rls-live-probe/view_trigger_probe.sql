-- Can anon use the default-ACL TRIGGER privilege it holds on markets_with_stats (rls_supa) to make the view
-- writable? Each step in a rolled-back transaction. set_updated_at() is the only trigger fn anon can EXECUTE.
\set ON_ERROR_STOP off
\echo '--- 1. anon CREATE TRIGGER INSTEAD OF INSERT on the view'
BEGIN;
SET LOCAL ROLE anon;
CREATE TRIGGER x_probe INSTEAD OF INSERT ON markets_with_stats FOR EACH ROW EXECUTE FUNCTION set_updated_at();
\echo '--- 2. anon INSERT through the view after its own trigger'
INSERT INTO markets_with_stats (slab_address) VALUES ('ANONSLAB');
RESET ROLE;
SELECT 'markets rows with ANONSLAB' AS chk, count(*) FROM markets WHERE slab_address = 'ANONSLAB';
ROLLBACK;
\echo '--- 3. same as authenticated, AFTER statement trigger (runs on any later client write attempt)'
BEGIN;
SET LOCAL ROLE authenticated;
CREATE TRIGGER x_probe2 AFTER INSERT ON markets_with_stats FOR EACH STATEMENT EXECUTE FUNCTION set_updated_at();
ROLLBACK;
\echo '--- 4. control: anon CREATE TRIGGER on a base table (REVOKE ALL there)'
BEGIN;
SET LOCAL ROLE anon;
CREATE TRIGGER x_probe3 BEFORE INSERT ON markets FOR EACH ROW EXECUTE FUNCTION set_updated_at();
ROLLBACK;
\echo '--- 5. after: triggers on the view'
SELECT count(*) AS triggers_on_view FROM pg_trigger WHERE tgrelid = 'markets_with_stats'::regclass;
