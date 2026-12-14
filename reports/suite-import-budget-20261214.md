# Suite import budget: one vitest.config.ts change vs the per-file shared stubs

Job J-20261214-IDX-PERF-REPORT-SUITEIMPORTBUDGET, 14 Dec 2026. Base feat/v22-indexer `fa49b0e`. Report only, no PR.
Data, configs and scripts: `~/agent-worker/reports/IDX-PERF-REPORT-SUITEIMPORTBUDGET-data/` (raw/<label>.{json,diag.json,log,meta,time}, summary.txt, perfile.txt).

## Verdict

- **Yes for the collect-time stubs, using variant B.** B is one `resolve.alias` in vitest.config.ts that points the bare `@percolatorct/shared` import at a Sentry-free stub. It passed 9/9 full suites with 0 failures and the same status for all 2380 test names as base. Compared with base in the same round, the medians are: CPU -26%, import -34%, wall -8%. The wall time is dominated by host load (17-67).
- Across the whole suite, B's per-file median collect total falls from 617 s to 378 s (-239 s). On the 29 test files that the open PRs touch it falls from 128 s to 80 s. So B already gets the gain of all the per-file stub PRs, and three times as much again in files those PRs never touch.
- **Pure config without a helper file (C2, `deps.optimizer.ssr` for shared + sdk) is not worth it.** It cut import by only 12% (median ratio). In 1 of 3 rounds it made import and wall worse, and each fresh cache dir pays a cold pre-bundle (transform up to 124 s). Combining it with the alias (CB) was no better than B alone.
- **Not every listed PR is covered.** Four PRs move the cold import inside tests after `resetModules`, so their cost shows as test time: #539 health-loop-progress, #525 network-single-resolver, #543 index-db-monitor and #528 index-startup-health. B does not change those (health-loop-progress test time 8.8 s base vs 13.3 s B, under noise), so they keep their own stubs. #521 (fake clock), #526 (realpg) and #527 (3-way diff) are not stub PRs.

## Method

- Scratch worktree `/tmp/sib-1214/wt` at fa49b0e, installed with `pnpm@10 install --frozen-lockfile`.
- `node ~/agent-worker/with-lock.mjs both --wait-min 30 -- driver.sh`: the lock came free after 721 s, and all 12 runs ran in one hold from 00:53 to 01:55Z at PRI 4.
- Rounds were interleaved: base, c2x, b, cb, then the same order twice more.
- Each run: `vitest run --config <cfg> --maxWorkers=4 --testTimeout=60000 --reporter=default --reporter=json --reporter=diag-reporter.mjs`. The diag reporter records per-file `collectDuration` (import) from `TestModule.diagnostic()`. Test time is the sum of assertion durations in the JSON reporter output.
- Variants (configs in -data/configs):
  - **c2x**: `test.deps.optimizer.ssr` with include `["@percolatorct/shared", "@percolatorct/sdk"]` and a cold `cacheDir` for each run.
  - **b**: `resolve.alias` `/^@percolatorct\/shared$/` -> `tests/helpers/sharedStub.ts`. The stub is the barrel's 15 `export *` submodules plus 7 no-op sentry functions, so it is the barrel minus `dist/sentry.js` (`@sentry/node`). shared 1.1.0's `dist/index.js` and `sentry.js` exports are unchanged since 4c17b26.
  - **cb**: b plus an optimizer for sdk.

## Results (vitest summary line, import/tests are worker-summed)

| run | load1 | wall s | CPU s | import s | tests s | pass/fail/pend |
|---|---|---|---|---|---|---|
| base1 | 28.8 | 223 | 176.4 | 518 | 95 | 2381/0/1 |
| c2x1 | 21.9 | 125 | 128.2 | 197 | 92 | 2381/0/1 |
| b1 | 19.6 | 90 | 121.0 | 148 | 65 | 2381/0/1 |
| cb1 | 16.7 | 142 | 131.2 | 224 | 91 | 2381/0/1 |
| base2 | 34.4 | 256 | 173.9 | 563 | 73 | 2381/0/1 |
| c2x2 | 32.4 | 387 | 138.5 | 668 | 187 | 2381/0/1 |
| b2 | 37.5 | 256 | 129.5 | 396 | 143 | 2381/0/1 |
| cb2 | 26.1 | 330 | 138.7 | 525 | 188 | 2381/0/1 |
| base3 | 25.8 | 495 | 183.4 | 1156 | 232 | 2381/0/1 |
| c2x3 | 28.0 | 491 | 142.6 | 1023 | 267 | 2381/0/1 |
| b3 | 25.3 | 454 | 137.9 | 757 | 333 | 2381/0/1 |
| cb3 | 27.5 | 464 | 141.7 | 779 | 211 | 2381/0/1 |

Within-round ratios against base (median of 3):

| variant | wall | CPU | import |
|---|---|---|---|
| c2x | 0.99 | 0.78 | 0.88 |
| b | 0.92 | 0.74 | 0.66 |
| cb | 0.94 | 0.77 | 0.67 |

- Name-level parity: all 12 runs report 2380 names with 0 status differences against base1. The xfail and the skip are unchanged.
- Per-file median sums (s), as all-files collect / all-files test / PR-files collect / PR-files test:
  - base: 617 / 81 / 128 / 17
  - c2x: 501 / 89 / 113 / 24
  - b: 378 / 105 / 80 / 27
  - cb: 498 / 137 / 109 / 42

  Test time drifts up under every variant (load). Collect is what the stubs target.
- Top base collect files (ms, base -> b):
  - TradeIndexer.lifecycle: 16478 -> 2826
  - v22-log-events-wiring: 13666 -> 3561
  - matcher-fill-poll: 13176 -> 2085
  - EventStreamService.indexing: 12264 -> 2486
  - storedLegsPrefetch.batch30.killers: 11745 -> 2784
  - None of the last four is in an open PR.

## Gate logs, 13 Dec (lock-free context)

- There are 20 indexer head-suite logs from 13 Dec that have a Duration line.
  - Import Σ is 325-2916 s, median ~1100 s.
  - Tests Σ is 85-433 s, median ~190 s.
- The #545 nolock log named in the goal was killed at ~305 s before its summary. Its locked rerun (`03-head-suite.log`) shows 570.9 s wall, import 1569 s, tests 235 s.

## Recommendation

1. Build one PR: `tests/helpers/sharedStub.ts` plus the alias in vitest.config.ts. Add a parity test that compares the stub's export names with the real barrel's and calls the 7 no-ops, because gate coverage counts tests/helpers.
   - No open PR touches vitest.config.ts. #517, #518 and #519 add their own `tests/helpers/{lightShared,sharedStub}.ts`, so pick one name to avoid a clash with #518.
2. Once it lands, close or trim the collect-time stub PRs as superseded: #509, #517, #518, #519, #520, #522, #523, #524, #536, #542.
3. Keep #539, #525, #543 and #528, which are in-test cold imports after resetModules. Judge #521, #526 and #527 on their own merits.
4. Do not adopt the optimizer (C2). Its import gain was 12% at fa49b0e, against 32% on one run at 4c17b26, and it was worse in round 2.

## Doubts

- Wall time is load-bound (load 17-67, base wall 223-495 s), so the CPU and import ratios within a round are the reliable numbers.
- n=3 for each variant.
- B means a helper file as well as the config line, so it is "config plus one stub", not config-only.
