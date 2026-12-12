# skipped_signatures: never re-indexed? (feat/v22-indexer d55fbca)

Job J-20261212-IDX-REPORT-SKIPPEDSIGSNEVERREINDEXED, 2026-12-12. Report only. No PR: the repeat insert does not fail
(Q2), so there is no failing-first test to fix against.

Base: the goal names b9ad44d. feat/v22-indexer is now d55fbca (b9ad44d + #481, a test-only change). Every
measurement below is at d55fbca.

## Answers

| # | question | answer |
|---|---|---|
| 1 | Is there a re-index path? | **No**, except LP-vault. Readers of `skipped_signatures`: 0. Writers of `reindexed_at`: 0. Skipped trade-indexer, v22-events and creator-lookup signatures are lost for good once the cursor commits past them. |
| 2 | Does a repeat (signature, source) insert survive on real PG? | **Yes.** Real writer, real PostgREST 16.6, PG 16.14: HTTP 201, row byte-identical, 0 PG errors, 0 writer errors. Not a bug. |
| 3 | Rows per day from free-devnet 429s? | **0 measured, and 0 by design.** 30-min live run: 0 rows. A 429 holds the cursor and never records a skip. |

## 1. Re-index path (static, d55fbca)

- One function touches the table: `recordSkippedSignatures` at `src/lib/skippedSignatures.ts:63`. It upserts at
  `:95-100` (`onConflict: "signature,source", ignoreDuplicates: true`) and never sends `reindexed_at`.
- `git grep -n "reindexed_at\|skipped_signatures"` outside the migrations and tests finds only comments
  (`src/db/traderNetPosition.ts:18-19`: "A SKIPPED SIGNATURE IS RECORDED, NOT RETRIED ... nothing re-indexes it
  automatically"; `webhook.ts:957`; `TradeIndexer.ts:850,1061`; `matcherFill.ts:298`; `lpVault/store.ts:70,463`) and
  the bench fake (`bench/dbcalls.bench.test.ts:42,49`). There is no reader, endpoint, retry loop or cron.
- `src/scripts/` has backfill-lp-vault.ts, backfill-price-zero-trades.ts and cleanup-corrupted-stats.ts. None of them
  reads `skipped_signatures`.
- The 19 call sites are listed in the 2026-12-09 report (IDX-REPORT-SKIPPEDSIGREINDEXLIVENESS). They are unchanged at
  d55fbca: TradeIndexer.ts:558/618/714/1062/1280, webhook.ts:443/958/1083/1097/1113,
  EventStreamService.ts:254/314/377/443, LpVaultIndexer.ts:268, autoMarketFields.ts:263/271.

Are skipped rows lost for good? It depends on the source:

- **trade-indexer.** Lost once the slab's cursor commits past the signature. The only retry is in memory, before the
  commit: a null tx is held up to `MAX_NULL_TX_HOLDS = 5` polls (`TradeIndexer.ts:77,604-620`), then recorded and
  passed. A cursor reset does not bring it back: with no cursor, the poller reads only the newest `maxSignatures=50`
  window (log line "TradeIndexerPolling started ... maxSignatures 50").
- **v22-events.** Lost. No script writes `v22_events` for an old signature.
- **creator-lookup.** Lost the same way. The market row keeps its fallback creator.
- **lp-vault.** Recoverable by hand. `src/scripts/backfill-lp-vault.ts --write` re-reads every registry's full
  history (`:4-15`, ephemeral cursor) and upserts idempotently. It does not read the table or set `reindexed_at`,
  so the row stays pending even after its events are restored. `LpVaultIndexer.ts:265-275` also reconciles open
  positions against on-chain shares.
- A webhook-path skip may be written anyway by the poller reading the same signature, and the reverse. That would
  be an accidental recovery, the row would stay pending, and I did not measure it.

## 2. Repeat (signature, source) insert on real Postgres

Setup: the real `recordSkippedSignatures` (d55fbca src via vitest) -> postgrest-js -> PostgREST 16.6 -> PG 16.14,
with all 25 migrations applied (supa stub: ok=25, failed=0). Result file: `out/writer-pg16.json`, 6/6 tests pass
(10 cases).

| case | HTTP | result |
|---|---|---|
| D1 same process, 2nd call | 0 requests | dropped by the in-memory `seen` set (`skippedSignatures.ts:64-69`); 0 logs, 0 Sentry |
| D2 after a restart (`seen` empty) | `POST /skipped_signatures?on_conflict=signature,source`, `Prefer: resolution=ignore-duplicates` -> **201**, empty body | row byte-identical (`2/trade-indexer/.../first/<same skipped_at>/NULL`); PG log has 0 new ERROR lines; the writer returns at `:101`; the error-text update is dropped |
| D3 contrast: plain POST with no on_conflict | 409 `23505` | the writer never sends this form |
| D4 batch of 1 existing + 1 new row | 201 | the new row is inserted, the old one is unchanged |
| D5 re-skip after `reindexed_at` was set | 201 | the row stays non-pending (pending=0) and the new error is dropped |
| M1-M5 table absent | 404 PGRST205 | the writer resolves and logs; the JSONL fallback is used when set; nothing back-fills the table |

The SQL behind D2 is `INSERT ... ON CONFLICT (signature, source) DO NOTHING`, so the UNIQUE index never raises.
**Sentry:** a repeat after a restart sends one "indexer skipped N transaction(s)" event (`:85-92`). That is the
per-skip alert, sent before the DB write. The DB write itself sends nothing. There is no UNIQUE-violation spam.

## 3. Skip rate from a 30-min run against devnet

Command (default launchd priority; scratch PG16 + PostgREST, no hosted DB):

```
scripts/pg.sh start 16; scripts/apply.sh 16 ssn <wt>/supabase/migrations supa; scripts/pg.sh prest-start 16 ssn
(cd <wt> && npx -y pnpm@10 install --frozen-lockfile --offline && npx tsc)
launchctl submit -l ssn.run2 -- /bin/bash scripts/run.sh <wt> 1800      # then: launchctl remove ssn.run2
scripts/summ.sh
```

`run.sh` runs the real `dist/index.js` with NETWORK=devnet and PROGRAM_ID=5NGgnU2j... (the live v2.2 wrapper;
ALL_PROGRAM_IDS adds 6kpg2wi7...). RPC_URL points at `fwd.mjs`, a counting, read-only forwarder to
https://api.devnet.solana.com. SUPABASE_URL points at `restproxy.mjs` -> PostgREST. There is no Helius key, so only
the poll paths ran: TradeIndexer, LpVaultIndexer, StatsCollector and market discovery.

Window: 2026-12-12 20:32:23 to 21:02:23 UTC (1,800 s). Discovery finished at 20:35:04 with 139 markets.

**Whole-window result (scratch DB, authoritative):** `skipped_signatures` = **0 rows**; the proxy saw 0 requests to
`/skipped_signatures`. The DB also had 105 markets registered, 1 trade cursor committed, 16 lp_vault_events and
0 trades.

RPC counters at 20:56:52 (1,480 s into the run; `out/run-snapshot-205652.txt`). launchd relaunched the job after it exited and truncated the log
and stats files, so the last ~5 min of counters are lost; the DB numbers above cover the whole window.

| method | 200 | 429 | 429 share |
|---|---|---|---|
| getProgramAccounts | 52 | 2,241 | 97.7 % |
| getSignaturesForAddress | 122 | 1,556 | 92.7 % |
| getTransaction (single) | 49 | 145 | 74.7 % |
| batch getTransaction | 10 | 97 (+80 JSON-RPC 429s inside a 200) | 98 % |
| getAccountInfo | 140 | 338 | 70.7 % |

- 1,224 transaction reads were requested. Log at 20:56: 3,536 web3 "429 ... Retrying" lines; 4 "cursor not advanced,
  will retry next poll" holds; 0 "SKIPPED"; 0 null-tx holds; 0 mass-skip breaker trips; ~65 "LP-vault sync failed"
  lines, all 429s.
- **Skip rate: 0 skips out of 1,224 tx reads under a 70-98 % 429 rate. That is 0 rows per day from 429s.** This
  matches the code:
  - a 429 batch error returns `failed: true, skipped: []` (`src/lib/tolerantTxFetch.ts:177`);
  - only `isPoisonTxError` (not transient AND unreadable, `:56-57`) adds to `skipped` (`:190-191`);
  - a 429 inside a 200 body is classed as transient by the regex at `:38`;
  - LP-vault sync throws on a 429 and retries in 30 s;
  - "Failed to get signatures after retries" (gSFA) returns false without committing the cursor (`TradeIndexer.ts:503-507`).
- The real cost of free devnet is **liveness, not skipped rows.** In 30 min the poller committed 1 cursor of 139
  markets and wrote 0 trades. Discovery took 2.7 min, and registration ran at ~1 market per 20-25 s. An operator
  alerting only on skipped_signatures sees nothing during this stall. The health and stall alerts are the right
  signal for it (see the health-stall memories).
- What can produce rows on devnet: a version-unsupported tx (poison); a confirmed signature that reads null for 5
  polls (25 min at the 300 s interval); a fill write failing MAX_WRITE_HOLDS polls; slab resolution failure; an
  undecodable TradeCpi; a webhook item rejection. None happened in this window.

## Smallest re-index design

New file `src/scripts/reindex-skipped-signatures.ts`, in the style of backfill-lp-vault.ts: dry-run by default,
`--apply`, `--source`, `--limit 100`.

1. List: `select signature, source, slab from skipped_signatures where network=$1 and reindexed_at is null order by
   skipped_at limit $n`. This uses `skipped_signatures_pending` (0.1 ms at 100k rows, from the 12-09 EXPLAIN).
2. Re-run each row through its own path:
   - trade-indexer: `getParsedTransaction`, then `TradeIndexer.processTransaction(tx, sig, slab, programIds, pass)`.
     When `slab` is `""` (webhook.ts:443), take the slab from the tx's account keys matched against `markets`.
   - v22-events: the same tx through the v22 events writer.
   - lp-vault: `backfill-lp-vault --registry <slab> --write`, once per registry.
   - creator-lookup: re-run the autoMarketFields lookup for the slab.
3. Mark only when the rows are written:
   `update skipped_signatures set reindexed_at=now() where signature=$1 and source=$2 and reindexed_at is null`.
   On failure, update `error` and leave the row pending.
4. Writer change, one line: when a signature that is already marked re-indexed is skipped again, reopen it. Today D5
   hides it. Either use `ignoreDuplicates: false` with `reindexed_at: null` and the new `error` in the payload, or
   do a follow-up UPDATE for the D5 case.
5. Alert on the table, not the per-process counter. Add `select=skipped_at&reindexed_at=is.null&order=skipped_at&limit=1`
   (0.05 ms at 1M rows, from the 12-11 perf report) to /health as `oldest_pending_skip_age_s`. Do not use
   `count=exact select=*`, which needs a seq scan at 100 % pending.
6. Fail-before test: seed one pending trade-indexer row plus a fake RPC that serves the tx. Before the change:
   0 trades and the row stays pending. After `--apply`: 1 trade and `reindexed_at` set. A second run is a no-op.

Schedule it (cron or an in-process timer) only after one manual devnet run.

## Doubts / not measured

- The free-devnet run reached only 1 of 139 trade cursors, so the per-trade-tx skip classes (null-5, poison) had
  little exposure. The 0 rows from 429s rests on the code path and the 1,224 reads, not on volume.
- Last ~5 min of RPC counters lost (launchd relaunch). The DB result covers the full window.
- I did not query the hosted devnet `skipped_signatures` row count (no hosted DB access in this job).
- Cross-path recovery (webhook vs poller) not measured.
