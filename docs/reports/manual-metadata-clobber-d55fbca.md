# Manual market identity vs every indexer write to `markets`, real PG16 (indexer d55fbca)

Job J-20261212-IDX-REPORT-MANUALMETADATACLOBBER, 2026-12-12. Report only: no src edits, no PR (no overwrite proven).
Base: `origin/feat/v22-indexer` = `d55fbca015cc29d06ebdaf27cf08f682da8bb24a`. Line numbers are at that SHA.

## Verdict

- **Every indexer write to `markets` honours `metadata_source='manual'`.** Across 152 manual-row checks in 7 scenarios, symbol/name/logo_url changed 0 times. The writers were the real exported ones, driven by a scratch vitest harness through supabase-js -> real PostgREST 16.6 -> a fresh PG16 with 25/25 migrations applied. Mocked: the RPC (a fake Connection on a cached devnet dump), the DAS/DexScreener fetches, and `@percolatorct/shared` swapped for `scripts/shared-stub.ts` (logger, withRetry, getNetwork, getConnection; getSupabase is the real supabase-js behind a /rest/v1-stripping pass-through proxy). None of these changes what a write sends.
- **The guard is in the SQL WHERE clause, not only the candidate filter.** A human PATCH landed between the refresh pass's candidate SELECT and its UPDATE, and it survived. Direct `updateAutoMarketMetadata` calls on manual rows returned `false` and changed 0 rows.
- **The re-measure matches 4c17b26 exactly.** That was the earlier job, IDX-REPORT-MANUALMETADATAREALPG on 2026-12-11. `git diff --stat 4c17b26 d55fbca -- src supabase scripts package.json` is empty: there are no writer, migration or dependency changes since then, only test files. All counts below were measured again on d55fbca.
- I opened no PR, because no overwrite exists to give a failing-first test.

## Census: every write to `markets` (`git grep '.from("markets")'` plus SQL in migrations)

| # | path (file:line) | write | guard | can change symbol/name/logo_url? |
|---|---|---|---|---|
| W1 | `insertMarketRow` `src/db/insertMarketRow.ts:81` (POST, `metadata_source:'auto'` :83) | INSERT only; on 23505 it reads the row back (:108) and never writes | n/a: INSERT never touches an existing row | no |
| W1b | registration pass `StatsCollector.registerNewMarkets` `StatsCollector.ts:699` -> `doSyncMarkets` :710 (missing-only filter) -> W1 at :988 | INSERT via W1 | as W1 | no |
| W2 | metadata refresh `refreshMarketMetadata` `src/services/StatsCollector.ts:491`, candidate `.eq("metadata_source","auto")` :494 | SELECT, then W2b | y (candidate filter plus SQL fence) | only on auto rows |
| W2b | `updateAutoMarketMetadata` `src/db/insertMarketRow.ts:169` | UPDATE symbol,name,logo_url | **y**: `.eq("metadata_source","auto")` :173 in the WHERE | only on auto rows |
| W3 | sweep re-enable `StatsCollector.ts:1121` | UPDATE indexer_excluded,status | excludes the 3 columns | no |
| W4 | sweep missing -> closed `StatsCollector.ts:1267` | UPDATE status,indexer_excluded | excludes the 3 columns | no |
| W5 | sweep Resolved -> paused `StatsCollector.ts:1281` | UPDATE status | excludes the 3 columns | no |
| W6 | sweep dust close `StatsCollector.ts:1294` | UPDATE status,indexer_excluded | excludes the 3 columns | no |
| W7 | volume rollup `StatsCollector.ts:653` | upsert into **`market_stats`**, not `markets`; no trigger writes back (the only markets trigger is `markets_set_updated_at`) | n/a | no |
| - | `src/scripts/cleanup-corrupted-stats.ts:69` / `:92` | manual ops script, not an indexer pass: `decimals` / OI and insurance stat columns only | excludes the 3 columns | no |
| - | migration `20260726191000_clear_guessed_sol_metadata.sql:24` | one-shot UPDATE to UNKNOWN | `metadata_source='auto'` in the predicate | only on auto rows (see M1) |

- No `upsert(... onConflict)` targets `markets` anywhere in src. The only upsert near it is W7, which goes to `market_stats`.
- `@percolatorct/shared` exports `insertMarket` (writes `markets`), but src never imports it (`git grep insertMarket -- src` hits only comments).
- Nothing calls `.rpc` to write markets. The only `.rpc` is `volume_24h_by_slab`, which is read-only.

## Real PG: manual-row before/after per path

The seeded manual identity is `MAN<i> / Manual market <i> / https://img.invalid/manual-<i>.png | NULL`, with `metadata_source='manual'`. "After" is a full-row diff against the row before that scenario.

| path | scenario | manual rows | guarded | identity before -> after | columns changed on manual rows |
|---|---|---|---|---|---|
| W1 | R1: direct `insertMarketRow` with EVIL identity + logo on 4 manual slabs -> `exists`, `exists_retired`, `exists_other_network`, `exists` | 4 | y | unchanged | none |
| W1b | R2: `registerNewMarkets`, all 71 devnet markets (65 inserted as `UNKNOWN`/auto) | 6 | y | unchanged | none |
| W2 | F1: refresh with DexScreener resolving every CA; human PATCH fired mid-pass | 15 | y | unchanged; race row final `HUMAN / Human edit mid-pass / human.png / manual` | none (10 auto rows got new identity from the indexer; the 11th auto diff is the race row, changed by the human PATCH while the indexer's UPDATE matched 0) |
| W2b | F1: `updateAutoMarketMetadata(EVIL)` on 2 manual + race row -> `false` x3 | 16 | y | unchanged | none |
| W3 | C1A: real `collect()`, all rows excluded | 37 | excludes cols | unchanged | `indexer_excluded` true->false x33, `status` active->paused x13, `updated_at` |
| W4-W6 | C1B: real `collect()` pass B | 37 | excludes cols | unchanged | `status` ->paused x13, ->closed x4, `indexer_excluded` false->true x4, `updated_at` |
| W7 | V1: real `syncVolumeForAllDBMarkets` | 37 | n/a | unchanged | none (0 market_stats rows) |

That is 152 checks with 0 identity changes. The status/excluded changes on manual rows are expected: the guard covers identity only.

The PG log (`log_statement='all'` on `authenticator`, `out/pg-markets-writes.txt`) shows every `markets` write PostgREST ran:

```
  73 INSERT INTO "public"."markets" (full row)                                              W1/W1b/M1 seeds
  14 UPDATE markets SET logo_url,name,symbol ... WHERE slab_address AND network AND metadata_source = $n   W2/W2b
   3 UPDATE markets SET indexer_excluded,status WHERE slab_address = ANY AND network         W3/W4
   2 UPDATE markets SET status WHERE ... AND status = $n                                      W5
   1 UPDATE markets SET indexer_excluded,status WHERE ... AND status <> $n                    W6
```

Every UPDATE that sets symbol/name/logo_url carries the `metadata_source` predicate, and no other UPDATE sets those columns.

## 191000 migration (M1, same as 4c17b26)

- It is idempotent. Runs went `UPDATE 2`, then `UPDATE 0`, then `UPDATE 0`, and the md5 was `104c5ee8c80da17a3b24e646a03371ef` after each of runs 1, 2 and 3.
- A manual SOL row with no logo is kept.
- A known false positive remains, unchanged. A genuine auto SOL row that the real `insertMarketRow` wrote with `logo_url NULL` gets renamed to `UNKNOWN / Market <slab8>` (run 4 `UPDATE 1` for a late registration), because indexer rows never carry `dex_pool_address`/`mainnet_ca`.
  - This is not a manual-row overwrite, and it is not reachable on v2.2 today: R2 wrote `UNKNOWN` for 65/65.
  - The failing-test sketch and fix options are in `../IDX-REPORT-MANUALMETADATAREALPG/REPORT.md`.

## Rerun

```
cd ~/agent-worker/reports/IDX-REPORT-MANUALMETADATACLOBBER
WT=<worktree> bash scripts/setup.sh d55fbca > out/setup.txt   # PG16 /tmp/idx-mmr-pg :55571, 25/25 ok
node scripts/mkjwt.mjs
/tmp/idx-msg-prest/postgrest/16.6/bin/postgrest /tmp/idx-mmr-jwt/prest.conf &   # :54571
bash scripts/run.sh <worktree> out/result.json                 # 50 s, vitest 1/1 passed
```

Outputs: `out/setup.txt`, `out/result.json`, `out/run.log`, `out/pg-run.log`, `out/pg-markets-writes.txt`.

## Limits

- The C1 sweep skips about 10 of the 71 cached accounts as non-tiling VERSION 19 slices, the same as at 4c17b26. The identity result is unaffected, because the W3-W6 payloads are status/excluded only.
- W7 ran with 0 trades, so the upsert itself was skipped. Its payload targets `market_stats` by construction.
- The app-side writer (percolator-launch) that sets `'manual'` is out of scope. It is simulated by SQL.
- The view migration (`markets_with_stats`, job IDX-BUG-MARKETSVIEWCOLUMNFREEZE) was not touched.
