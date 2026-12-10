# IDX-REPORT-RLSGRANTSLIVEPROBE: live RLS and grants probe, percolator-indexer feat/v22-indexer 9d8a905

Job J-20261209-IDX-REPORT-RLSGRANTSLIVEPROBE, 2026-12-10. Report only. **Verdict: no exposure, no PR.**

## Outcome

- **0 browser writes.** anon, authenticated and the no-header request (= anon) cannot INSERT, UPDATE, DELETE or TRUNCATE any of the 16 public tables. This holds through raw SQL (SET ROLE) and through the real PostgREST 16.6. It holds per table and per column, in both ACL models (Supabase default ACL and plain Postgres).
- **0 client RPC.** `cleanup_old_trades(integer)` and `volume_24h_by_slab(text)` give 42501 / HTTP 401 for anon and 403 for authenticated. `set_updated_at()` is EXECUTE-able but is a trigger function (0A000, not exposed in OpenAPI).
- **0 SECURITY DEFINER** functions in any non-system schema.
- **1 view** (`markets_with_stats`), with `security_invoker=on`.
- **No money table is readable beyond the intended public set.** anon/auth read `markets`, `market_stats`, `oracle_markets` and `markets_with_stats` in full, and `trades` only through 4 columns (trader, size, created_at, size_provenance). That is exactly what 20261119120000:16-20 promises. They get 42501 on `lp_vault_positions`, `lp_vault_events`, `v22_events`, the cursors, `skipped_signatures` and all 5 launch-app tables.
- **The probe is shown to bite.** 6/6 planted mutants are flagged: trades INSERT, markets column UPDATE, LP TRUNCATE, SECURITY DEFINER fn, a plain view and an LP read. On the base all 5 flags are 0. The service_role control writes through PostgREST (204/200), so the HTTP path does detect allowed writes.
- **Forward check, open PR #423.** Base + its `20261123120000_volume_rollup_text_volume.sql` gives the same result: 0 flags, and volume_24h_by_slab is still 401/403 for clients. (#423's own branch is behind base: from zero it fails at 20261001020000 because 20260726191500 is missing. It needs a rebase before merge.)

## Setup (rerunnable, one command)

```
~/agent-worker/reports/IDX-REPORT-RLSGRANTSLIVEPROBE/harness/run.sh <worktree> [outdir]   # ~45 s
~/agent-worker/reports/IDX-REPORT-RLSGRANTSLIVEPROBE/harness/mutants.sh                    # sensitivity control, ~10 s
```

- Scratch Homebrew PG16 cluster at /tmp/idx-rlslive-20261210 (socket only, port 55641). PostgREST 16.6 runs from the patched Homebrew bottle on 127.0.0.1:54641 with `PGRST_DB_TX_END=rollback`, so even the allowed control writes leave the seed intact. The JWTs are local HS256 tokens signed with a random scratch secret.
- `git archive HEAD` snapshot of `supabase/migrations` + `migrations/`. **26 files applied** (25 supabase/migrations + 1 migrations/), 0 failures, `ON_ERROR_STOP`, `--single-transaction` per file. This is done twice:
  - `rls_supa`: the stub has the hosted Supabase default ACL (ALL on new public tables/sequences/functions to anon, authenticated, service_role). This is the model of the hosted project.
  - `rls_plain`: same roles, no default ACL.
- One seed row per table (as owner), so SELECT/UPDATE/DELETE have targets.
- Probes:
  - `sqlprobe.sql`: 1,246 attempts per DB, each in a subtransaction that always rolls back. It covers 16 tables + 1 view x {anon, authenticated} x {SELECT, INSERT, UPDATE, DELETE, TRUNCATE}, per-column SELECT/INSERT/UPDATE, and EXECUTE of each public fn with NULL args.
  - `httpprobe.mjs`: 2,368 requests plus 2 OpenAPI captures, with roles none/anon/authenticated/service_role. Per object: GET `select=*`, POST `{}`, unfiltered DELETE, and per column GET `select=c`, POST `{c:null}`, PATCH `{c:null}`. Per rpc: POST with null args, and GET.
  - `timeline.sh`: applies the files one by one and lists every client write/exec grant after each file.
  - `view_trigger_probe.sql`: see N1.
- Classification: `ALLOWED` = the statement ran. `DENIED` = 42501. `PASSED-PRIV` = the privilege check passed and the statement failed later (NOT NULL etc.); this counts as an exposure. 55000/42809 on the join view are not counted: PG rejects a non-updatable view before it checks privileges (rls_plain gives the same 55000 with only SELECT granted).
- Raw outputs are in out/: setup.txt, catalog-{supa,plain}.txt, sql-{supa,plain}.txt, http-supa.txt, timeline.txt, matrix.md, mutants/*, view-trigger-{supa,plain}.txt, and out-base+pr423/.

## Matrix (rls_supa; rls_plain is identical line for line in the SQL probe)

Full per-column tables: out/matrix.md. Summary (no = 42501; SQL = SET ROLE; HTTP codes: anon/none 401, authenticated 403):

| object | anon / authenticated SELECT | INSERT | UPDATE (every column) | DELETE | TRUNCATE (SQL) | source of the read grant |
|---|---|---|---|---|---|---|
| markets | ALLOW (all 24 cols; HTTP 200) | no | no | no | no | v17_baseline:190, :205 |
| market_stats | ALLOW (8 cols) | no | no | no | no | v17_baseline:191, :205 |
| oracle_markets | ALLOW (8 cols) | no | no | no | no | v17_baseline:192, :205 |
| trades | table no; cols trader, size, created_at, size_provenance ALLOW; other 11 cols no | no | no | no | no | v17_baseline:194, :207; 20261018120000:17; 20261119120000:47-48 |
| markets_with_stats (view, security_invoker=on) | ALLOW (29 cols) | no (55000) | no (55000) | no (55000) | no (42809) | v17_baseline:209 / 20260726192000:36 |
| lp_vault_positions | no | no | no | no | no | revoked 20260929120000:88-89 |
| lp_vault_events | no | no | no | no | no | 20260929120000:88 |
| lp_vault_sync_cursor | no | no | no | no | no | 20261015120000:40 |
| v22_events | no | no | no | no | no | 20261007120000:33 |
| skipped_signatures | no | no | no | no | no | 20261005120000:32 |
| trade_indexer_cursor | no | no | no | no | no | 20261114120000:26 |
| faucet_claims, devnet_mints, devnet_airdrop_claims, auto_fund_log, market_challenges | no | no | no | no | no | 20261119120000:29-30 (F1) |

| function | anon | authenticated | HTTP /rpc anon / auth / service_role |
|---|---|---|---|
| cleanup_old_trades(integer) | no | no | 401 / 403 / 204 (control) (20261119120000:42-43) |
| volume_24h_by_slab(text) | no | no | 401 / 403 / 200 (control) (20261119120000:34-35) |
| set_updated_at() | EXECUTE granted, 0A000 trigger-only | same | not exposed |

Anonymous OpenAPI root advertises only: /market_stats, /markets, /markets_with_stats, /oracle_markets, /trades.
Sequences: anon/auth hold no USAGE/UPDATE on skipped_signatures_id_seq or v22_events_id_seq.

## Flagged items (none is a browser write)

**N1. The anon TRIGGER grant on `markets_with_stats` is live, not only nominal. Hygiene, not reachable from REST.**
- Cause: 20260726192000_view_metadata_source.sql:20 re-creates the view under the Supabase default ACL (anon/auth get arwdDxt). :36 then only adds SELECT, and nothing revokes the rest.
- Proof (`view_trigger_probe.sql`, rolled back): in rls_supa, `SET ROLE anon; CREATE TRIGGER ... INSTEAD OF INSERT ON markets_with_stats ... EXECUTE FUNCTION set_updated_at()` succeeds. A following anon INSERT into the view returns `INSERT 0 1` and writes 0 rows to `markets`. authenticated can add an AFTER STATEMENT trigger too. The same steps on a base table give 42501, and rls_plain gives 42501.
- Impact: a DDL change by a client role on a shared object. It has no data effect, because the only fn anon can execute is set_updated_at and nobody writes the view. It needs a raw SQL session as anon, which only the authenticator login (server-side credential) can open. PostgREST never issues DDL.
- PR #416 allowlists this as L3 "inert". It is inert for data, but anon can still create triggers on the view.
- Smallest fix if wanted: `REVOKE ALL ON markets_with_stats FROM anon, authenticated; GRANT SELECT ON markets_with_stats TO anon, authenticated;`. That would let #416 drop its only allowlist entry. Not filed: no write exposure, and it is #416's area.

**N2. Window state if the hosted project lacks 20261119120000 (timeline.txt).**
- After 20260729150000_restore_app_tables.sql there are 50 client grants: I/U/D/T on the 5 launch-app tables for both roles (default ACL; :130-134 enables RLS but never revokes), SELECT on them, EXECUTE on cleanup_old_trades (v17_baseline:169) and volume_24h_by_slab (20260726180000:19, :47 revokes only PUBLIC), and the view without security_invoker (20260726192000:20).
- 20261119120000 takes the count to 0, and the two later files keep it at 0.
- This repeats the earlier C1/F1-F4 findings and is fixed in the repo. Whether the hosted DB has the file applied is not visible from here; the header query at 20261119120000:5-14 is the read-only check.

**N3. Latent pattern (mutant M5).** Under the default ACL, any future plain view gets anon ALL. A single-table view runs with owner rights, so it bypasses RLS. Planted `CREATE VIEW m5_lp_positions AS SELECT * FROM lp_vault_positions` gave anon/auth SELECT of LP rows, plus UPDATE and DELETE of them (82 write cells, 40 read cells). #416's static test is aimed at exactly this, so nothing new is filed.

## Not done / doubts

- Hosted Supabase was not touched (rules: no prod). The local model is the repo's own migrations on top of a stub of Supabase roles and the default ACL. Real Supabase also has graphql_public, storage and realtime schemas; only `public` is exposed here, matching PGRST_DB_SCHEMAS.
- Write attempts used NULL/DEFAULT values. Privilege is checked before data, so a 42501 there is conclusive. Policies would have to be bypassed by a realistic row, and no anon/auth write policy exists (pg_policies: 4 SELECT-only `public_read`).
- Full vitest suite not run: no repo code changed.
