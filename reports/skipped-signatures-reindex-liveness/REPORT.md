# skipped_signatures: is a skipped trade ever re-indexed? (feat/v22-indexer 9d8a905)

Job J-20261209-IDX-REPORT-SKIPPEDSIGREINDEXLIVENESS, 2026-12-09. Report only, no product change, no PR.

## Verdict

**No.** No code reads `skipped_signatures` or sets `reindexed_at`. A skipped trade, LP-vault or creator transaction
stays missing from `trades` / `lp_vault_events` (volume, PnL history, LP cost basis) until a person re-indexes it by
hand, and there is no tool for that. The table is an alert log. The `skipped_signatures_pending` index serves a
query that nothing runs.

## 1. Writers and readers (src/; there is no top-level scripts/, src/scripts/ has 0 hits)

Only one function touches the table: `recordSkippedSignatures` at `src/lib/skippedSignatures.ts:63`. It upserts at
`:95-100` with `onConflict: "signature,source", ignoreDuplicates: true` and sends no `reindexed_at`.

Its call sites:

| file:line | source | trigger |
|---|---|---|
| src/services/TradeIndexer.ts:558 | trade-indexer | batch fetch could not read the tx (X-1) |
| src/services/TradeIndexer.ts:618 | trade-indexer | null tx after MAX_NULL_TX_HOLDS polls |
| src/services/TradeIndexer.ts:714 | trade-indexer | fill write failed MAX_WRITE_HOLDS+ polls (poison) |
| src/services/TradeIndexer.ts:1062 | trade-indexer | slab/market resolution failed |
| src/services/TradeIndexer.ts:1280 | trade-indexer | TradeCpi fill not decodable |
| src/routes/webhook.ts:443 | trade-indexer | webhook item rejected (**slab ""**) |
| src/routes/webhook.ts:958 | trade-indexer | slab resolution failed |
| src/routes/webhook.ts:1083 / 1097 / 1113 | trade-indexer | TradeCpi no innerInstructions / undecodable / lot_exp unreadable |
| src/services/EventStreamService.ts:254 | v22-events | v22_events rows not written |
| src/services/EventStreamService.ts:314 / 377 / 443 | trade-indexer | TradeCpi undecodable / lot_exp unreadable / other |
| src/services/LpVaultIndexer.ts:268 | lp-vault | unreadable LP tx; the cursor moves past it |
| src/db/autoMarketFields.ts:263 / 271 | creator-lookup | creator-lookup tx unreadable |

- **Readers: 0** in src. `src/index.ts:19` only imports `assertSkippedSignatureSinkReady`, a boot check on the file
  path.
- **`reindexed_at` writers: 0.** It appears only in the migration.
- Other repos: no `skipped_signatures` hits in local percolator-launch, percolator-app or percolator-meta (working
  tree, origin/main and feat/v22-app). percolator-ops has ledger notes only. The ops ledger
  (indexer-db-review-2026-10-14.md:517) lists pg_cron retention as a to-do; it is not built.
- The code says the same thing: `src/db/traderNetPosition.ts:18-19` reads "A SKIPPED SIGNATURE IS RECORDED, NOT
  RETRIED ... nothing re-indexes it automatically". `TradeIndexer.ts:1061` says "retryable", but nothing retries it.
- The only in-memory retry happens before the write, not after. `TradeIndexer.ts:617` says "recorded once, then
  passed ... until it reads non-null or the slab commits". So a tx is re-tried only while it is still inside an
  uncommitted cursor window. Once the cursor commits past it, it is gone.
- LP-vault partly makes up for it: `LpVaultIndexer.ts:270+` reconciles open positions against on-chain shares. That
  fixes share counts but not the missing event rows or their cost basis.

## 2. Same (signature, source) inserted twice through the real writer

Setup: real `recordSkippedSignatures` -> real postgrest-js 2.100.1 -> real PostgREST 16.6 -> PG 16.14, with all 25
migrations replayed (supa stub: 25 ok, 0 failed). File `out/writer-pg16.json`, 6/6 cases.

- **D1, same process:** the second call is dropped by the in-memory `seen` set. 0 HTTP requests, 0 logs, 0 Sentry
  events. The first row keeps its original error text.
- **D2, after a restart (`seen` cleared):** an ignored conflict. The POST goes to `?on_conflict=signature,source`
  with `Prefer: resolution=ignore-duplicates` and returns 201 with an empty body. The writer logs no error and the PG
  log shows no ERROR. The row stays byte-identical (same id, error and skipped_at). The new error text is dropped,
  and there is no count of repeat skips. The skip is still logged and sent to Sentry again.
- **D3, for comparison:** a plain POST without `on_conflict` returns 409 / 23505. The writer never does this.
- **D4, one old and one new row in one batch:** 201. The new row is inserted and the old one is left unchanged.
- **D5, re-skip after an operator set `reindexed_at`:** the row stays at pending = 0 and the new error is dropped.
  If a re-index fails again later, the table will not show it.

## 3. Table absent (migration not applied)

The table was renamed and PostgREST's schema cache reloaded. In every case the writer resolved and never threw.

- **M1, no `SKIPPED_SIGNATURES_FILE`:** HTTP 404 `PGRST205` "Could not find the table 'public.skipped_signatures'".
  The writer logs:
  - one error line per signature ("SKIPPED unreadable transaction ...", with the full signature, slab and source);
  - one error line, "table write failed and no SKIPPED_SIGNATURES_FILE is set", listing the signatures.
  Sentry gets one event, "indexer skipped 2 transaction(s)", with the signatures in `extra`.
  The Sentry event is the per-skip one, sent **before** the DB write. The table failure itself is not sent to
  Sentry: the shared `logger.js` has no Sentry hook.
- **M2, file set:** the writer logs a warning ("appended to file instead"). The JSONL file gets one line per row with
  signature, source, slab, error, network and an `at` timestamp.
- **M3, file set but its directory is gone at runtime:** the writer logs an error, "could not persist skipped
  signatures anywhere", with the signatures, then resolves.
- **M4, restart while the table is still absent:** the same 404 and the same logs again (1 HTTP request).
- **M5, after the table comes back:** none of the signatures from M1-M3 are in it (m1/m2/m3 rows = 0). Nothing
  replays the JSONL file or the logs into the table.

**Conclusion:** the migration header is accurate (log + Sentry + JSONL when set). Anything skipped while the table
was missing exists only in logs, Sentry or the JSONL file.

## 4. EXPLAIN on 100k rows (PG16, the migration's table and indexes, ANALYZE, buffers)

Files: `out/explain-pend1.0.txt` (100 % pending: today, since nothing sets `reindexed_at`) and
`out/explain-pend0.01.txt` (1 % pending).

| query | 100 % pending | 1 % pending (1,036 rows) |
|---|---|---|
| oldest 100 pending, `ORDER BY skipped_at LIMIT 100` | Index Scan skipped_signatures_pending, 7 bufs, 0.107 ms | same index, 91 bufs, 0.132 ms |
| `count(*) WHERE reindexed_at IS NULL` | **Seq Scan**, 2,565 bufs, 239.5 ms | Index Only Scan pending, 0.867 ms |
| all pending, oldest first | Index Scan pending, 100k rows, 170 ms | Index Scan pending, 0.751 ms |
| one source, oldest 100 | Index Scan pending (filter), 0.076 ms | 0.158 ms |
| mark one re-indexed by (signature, source) | Index Scan on the unique key, 2.4 ms | 5.4 ms |

- Sizes: heap 20 MB, unique index 17 MB, pending index 3.9 MB at 100 % pending (56 kB at 1 %).
- The index does its job for a re-index worker's list query. Because nothing ever clears `reindexed_at`, the partial
  index covers the whole table, and the pending count falls back to a sequential scan. That scan is cheap at 100k
  rows (the Mac mini was under load during the run).

## Smallest follow-up job

**IDX-FIX-SKIPPEDSIG-REINDEX:** add `src/scripts/reindex-skipped-signatures.ts` (dry-run by default, `--apply`, in
the style of backfill-lp-vault.ts).

1. Read pending rows for the current network, oldest first, `LIMIT n` (uses `skipped_signatures_pending`).
2. Fetch each tx and send it through the existing per-source path: `TradeIndexer.processTransaction` (trade-indexer),
   the LP-vault decode + fold (lp-vault), or the v22 events writer (v22-events).
3. Set `reindexed_at = now()` only when the tx is read and its rows are written. On failure, leave it pending and
   store the new `error`. This needs a `DO UPDATE SET error = excluded.error` path or a separate UPDATE.
4. Option: an `--from-jsonl` flag for skips recorded while the table was absent.
5. Fail-before test: seed a skipped trade signature against the fake RPC. The `trades` row count is 0 and the row
   stays pending before the change; after `--apply` the row count is 1 and `reindexed_at` is set.

Leave scheduling (cron or an in-process timer) to a second job, after the script has run by hand once on devnet.

Smaller findings to fold into that job:
- (a) `webhook.ts:443` records `slab: ""`, so a re-index has no slab and must derive it from the tx.
- (b) A re-skip after `reindexed_at` is set leaves the row non-pending (D5). The re-index path must handle this,
  e.g. reset `reindexed_at` to NULL on conflict.
- (c) Nothing alerts on the pending count. The metric is a per-process counter that resets on restart.

## Not measured / doubts

- Whether a trade skipped on one path (for example the webhook) is indexed anyway by the other path (the poller
  reading the same signature). That would be accidental cross-path recovery, not recovery from the table, and the
  row would stay pending forever either way.
- The real devnet row count in `skipped_signatures`: I did not query the hosted DB.

## Re-run

```
scripts/pg.sh start 16
scripts/apply.sh 16 ssg <wt>/supabase/migrations supa
scripts/pg.sh prest-start 16 ssg
cp scripts/zz-ssr-writer.realprest.test.ts <wt>/tests/
(cd <wt> && NETWORK=devnet SSR_WT=<wt> SSR_OUT=out/writer-pg16.json npx vitest run --maxWorkers=4 tests/zz-ssr-writer.realprest.test.ts)
rm <wt>/tests/zz-ssr-writer.realprest.test.ts
psql -h 127.0.0.1 -p 57616 -U postgres -d ssg -v pend=1.0 -f scripts/explain100k.sql
```

Ports: PG 57616, PostgREST 57816. Data: /tmp/ssr. PostgREST binary: /tmp/ssr/prest, extracted from the Homebrew
bottle cache and relinked.
