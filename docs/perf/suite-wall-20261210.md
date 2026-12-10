# Indexer suite wall-time report (J-20261210-IDX-PERF-REPORT-SUITEWALLTOP)

Base feat/v22-indexer @ 9d8a905, vitest 4.1.12, Mac mini (14 cores), load 13-41. Report only: no src or test change, no PR.
All 18 runs ran in a clean worktree in two `with-lock both` holds (13:13-13:46Z and 13:46-13:56Z, 2026-12-10), one after another, at the
agent-worker priority (PRI 4, the same as merge gates). Each run used `--reporter=default --reporter=json`, with wall time from Date.now and CPU from `/usr/bin/time -p`.
The scratch configs were copies of vitest.config.ts with `pool`/`isolate` added (`.perf-vitest.<setting>.config.ts`, deleted afterwards).
Raw data and scripts: `~/agent-worker/reports/IDX-PERF-REPORT-SUITEWALLTOP/` (run.sh, analyze.mjs, rank-log.mjs, analysis.md, raw/*.json|log|meta|time).

Clean counts on every passing run: **2376 tests = 2375 passed, 0 failed, 1 expected fail, 1 skipped** (197 files).

## 1. Baseline: repo command x3, with --maxWorkers=4 x3 (interleaved)

| run | command | wall s | CPU s | pass | fail | xfail | skip |
|---|---|---|---|---|---|---|---|
| A1 | `npx vitest run` (forks, isolate, 13 workers) | 172.7 | 306 | 2372 | **2** | 1 | 1 |
| A2 | same | 206.5 | 231 | 2375 | 0 | 1 | 1 |
| A3 | same | 229.7 | 279 | 2369 | **5** | 1 | 1 |
| B1 | `npx vitest run --maxWorkers=4` | 262.8 | 259 | 2375 | 0 | 1 | 1 |
| B2 | same | 149.0 | 224 | 2375 | 0 | 1 | 1 |
| B3 | same | 155.6 | 286 | 2375 | 0 | 1 | 1 |

B1 started at load 41, just after A1. Vitest's own summary for A1-A3 shows import time summed over workers at 1183-1910 s, against 258-674 s with 4 workers.
With 13 workers the cold imports compete for CPU, which makes the runs slower and causes the timeouts below.

## 2. Top 15 slowest files (median of A1-A3, B1-B3; default-reporter file time, which includes beforeAll/afterAll but not the file's import)

The JSON reporter's endTime-startTime leaves out the file's hooks, so it hides the real-PG file. This table uses the default reporter's per-file time (`rank-log.mjs`).

| # | median s | per run | file | what makes it slow |
|---|---|---|---|---|
| 1 | 17.3 | 19.6, 13.9, 23.7, 15.0, 29.7, 10.2 | health-loop-progress.test.ts | fake timers drive the whole `src/index.ts` through 30 fake minutes, twice (controls): 120 /health samples, each up to 60 `advanceTimersByTimeAsync(250)`; CPU-bound |
| 2 | 13.0 | 11.7, 20.1, 14.3, 11.7, 19.2, 8.0 | trade-dedup-195.realpg.test.ts | **real Postgres 16**: `initdb` + `pg_ctl start` of a throwaway cluster in /tmp in beforeAll, migrations applied, 9 tests (0.35 s of test bodies). PG16 is installed on this host, so it runs. Belongs to PR #479's job (J-20261209-IDX-FLAKY-TRADEDEDUP195AFTERALL), not touched here |
| 3 | 8.9 | 10.4, 7.5, 19.5, 5.2, 20.3, 4.4 | lib/sentryScrub.test.ts | real Sentry client (`initSentry`) + stub HTTP servers on 127.0.0.1, polls for the event every 100 ms real time (up to 10 s) |
| 4 | 7.8 | 8.5, 7.8, 7.8, 8.3, 7.6, 7.8 | services/MarketDiscovery.lightErr.test.ts | http429 case: real web3 Connection retries 429 with its built-in backoff (~7.5 s real sleeps); constant across load |
| 5 | 6.9 | 28.9, 7.2, 20.0, 6.5, 2.8, 3.4 | env-parse-remaining.test.ts | first spec: `vi.resetModules()` then cold `import("../src/services/TradeIndexer.js")` (shared = Sentry + OTel) in the test body, under the 10 s timeout |
| 6 | 6.2 | 11.1, 6.7, 18.1, 5.8, 3.0, 2.9 | index-db-monitor.test.ts | first spec cold-imports `src/index.ts` (whole app) + fake timers |
| 7 | 6.0 | 11.2, 7.0, 20.6, 5.0, 2.7, 2.9 | network-single-resolver.test.ts | same pattern: cold imports of @percolatorct/shared + 6 src/db modules after `resetModules` in the first spec |
| 8 | 4.8 | 10.0, 6.2, 18.1, 3.4, 2.9, 2.7 | index-startup-health.test.ts | first spec cold-imports `src/index.ts` + fake timers |
| 9 | 3.9 | 5.8, 4.5, 3.9, 3.8, 3.9, 3.8 | scripts/backfill-price-zero-trades.main.test.ts | real 200 ms `setTimeout` between batches in the script (src/scripts/backfill-price-zero-trades.ts:269), 2500-row paging |
| 10 | 3.1 | 3.1 x6 | services/EventStreamService.v22WriteFailed.killers.test.ts | real retry sleeps in `insertV22EventsWithRetry` (250 + 500 ms per failing write, src/db/insertV22Events.ts:142), ~4 cases |
| 11 | 2.5 | 2.8, 2.7, 3.1, 2.3, 2.1, 2.1 | lib/rpcDeadline.test.ts | real HTTP server trickling 1 byte / 100 ms + a real 1.5 s wait (line 168); constant |
| 12 | 2.5 | 5.9, 1.8, 7.0, 3.0, 1.2, 2.0 | lp-vault-reconcile-batch.test.ts | CPU: 501-row / 101-position reconcile folds over fakes |
| 13 | 2.4 | 9.5, 1.7, 2.0, 4.3, 2.2, 2.6 | parsers/percolatorTxParser.diff.test.ts | CPU: 2000 + 3000 seeded txs through two parsers |
| 14 | 2.3 | 4.6, 1.8, 8.2, 2.8, 1.4, 1.3 | lp-vault-cost-basis-207.test.ts | CPU: builds and drains 20,005 fake signatures |
| 15 | 1.8 | 2.3, 3.2, 5.0, 1.4, 0.7, 0.9 | lpVault/decoder.test.ts | `Keypair.generate()` (ed25519 keygen) per fixture key |

Next: TradeIndexer.durableCursor 1.6 and EventStreamService.v22WriteFailed 1.6 (both real retry backoff, constant), v22-events-write-failure 1.5, matcher-fill-base58 1.4.
No file uses PostgREST over the network or reaches devnet. The only real external process is the PG16 cluster in #2.
Files 5-8 depend on load (2.7 s idle to 29 s loaded). Files 4, 9, 10 and 11 cost the same every run because of real sleeps.
The 1 skip is `EventStreamService.test.ts > resolves slab from string-pubkey jsonParsed entries`. The 1 expected fail is `matcher-ctx-deadline.killers.test.ts` CLK-1 (`it.fails`).


## 3. Tests that passed in one run and failed in another (isolate on)

All failures happened under the repo's own command (13 workers, 10 s testTimeout). None happened in the 15 runs with 4 workers (B1-3, Fiso1-4, Tiso1-4).

| test | runs failed | failure text |
|---|---|---|
| env-parse-remaining.test.ts > A: INDEXER_MAX_WRITE_HOLDS > "-3" falls back to 5 | A1 (26.9 s), A3 (17.9 s) | `Error: Test timed out in 10000ms.` at tests/env-parse-remaining.test.ts:19:55 |
| network-single-resolver.test.ts > NET-SPLIT ... > NETWORK="devnet": trades, markets, v22_events, cursor and skipped rows use CURRENT_NETWORK | A1 (10.6 s), A3 | `Error: Test timed out in 10000ms.` at tests/network-single-resolver.test.ts:48:90 |
| index-db-monitor.test.ts > D-1 > alerts 'connection lost' once when supabase resolves { error }, and 'restored' when it recovers | A3 (16.7 s) | `Error: Test timed out in 10000ms.` at tests/index-db-monitor.test.ts:133:3 |
| index-db-monitor.test.ts > D-1 > alerts when the probe hangs past its timeout | A3 | `AssertionError: no 'connection lost' alert on a { error } result: expected [] to have a length of 1 but got +0` (knock-on from the timed-out first spec) |
| index-db-monitor.test.ts > D-1 > still alerts when the probe throws (pre-existing path) | A3 | `AssertionError: expected [] to have a length of 1 but got +0` (knock-on) |

Cause: the first spec of each file pays for a cold import of the Sentry/OTel-heavy module graph inside the test body. At 13 workers that import alone takes more than 10 s.
The gate passes `--testTimeout=60000 --maxWorkers=4`, so it hides this. Even so, 131 indexer gate suite logs in ~/agent-worker/logs/gate still list `FAIL` for sentryScrub (8x, 5 of them timeouts),
index-db-monitor (7x), env-parse-remaining (2x) and network-single-resolver (1x).

## 4. Pool / isolate matrix (all `--maxWorkers=4`, scratch config, interleaved)

| setting | runs | wall s per run | median wall s | median CPU s | counts (pass/fail/xfail/skip) |
|---|---|---|---|---|---|
| forks + isolate (= repo default) | B1-3, Fiso1-4 | 263, 149, 156, 119, 129, 161, 147 | 149.0 | 259 | 2375/0/1/1 every run, names identical |
| threads + isolate | Tiso1-4 | 135, 150, 132, 153 | 142.8 | 235 | 2375/0/1/1 every run, names identical to B2 |
| forks + isolate=false | Fno1-2 | 43, 91 | 67.2 | 41 | **1934/441 and 1903/472 failing**, 66 files |
| threads + isolate=false | Tno1-2 | 49, 30 | 39.5 | 41 | **1933/442 and 1973/394 failing**, 62 files |
| (ref) defaults, 13 workers | A1-3 | 173, 207, 230 | 206.5 | 279 | 2 / 0 / 5 failing (timeouts) |

isolate=false cuts summed import time from ~300 s to ~30 s, but vi.mock, stubEnv and module state leak between files. The top failure texts were
`expected "vi.fn()" to be called N times` (138x), `expected [] to have a length of N` (121x) and `SUPABASE_URL and SUPABASE_KEY must be set` (53x). The set of failing files changes from run to run (victims depend on order), so it is not usable.

## Recommendation

1. **Add `maxWorkers: 4` to vitest.config.ts.** The counts match exactly (2375/0/1/1, the same as the clean default run A2, test by test).
   With it the repo's own `npx vitest run` stops failing 2 of 3 runs on 10 s cold-import timeouts, and median wall drops 206.5 -> 149 s (-28 %).
   Gates already pass `--maxWorkers=4`, so gate time does not change. The gain is local and worktree reruns that use the plain command.
2. `pool: "threads"` kept the counts identical in 4/4 runs and used 9 % less CPU (235 vs 259 s), with the tightest spread (225-239 s).
   Wall time is within noise (143 vs 149 s). It is worth taking only as a CPU saving when several gates share the host. It is not recommended as a wall-time fix.
3. Do not set `isolate: false` (400-470 failures).
4. Test-side follow-ups (not config, not done here): move the cold `import()` of the first spec into a `beforeAll(..., 120_000)` in env-parse-remaining,
   network-single-resolver, index-db-monitor and index-startup-health. Cut health-loop-progress's two 30-minute controls (or sample every 60 s).
   Inject the retry delay in `insertV22EventsWithRetry` and the backfill's 200 ms pause so tests can pass 0.
