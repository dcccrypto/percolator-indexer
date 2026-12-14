# Suite import budget: one vitest.config.ts change vs the per-file shared stubs (WIP)

Job J-20261214-IDX-PERF-REPORT-SUITEIMPORTBUDGET, 14 Dec 2026. Base feat/v22-indexer `fa49b0e`. Report only, no PR.

## Gate logs, 13 Dec (lock-free, already measured)

20 indexer head-suite logs with a Duration line (`~/agent-worker/logs/gate/percolator-indexer-pr*/0*-head-suite*.log`, 13 Dec):
import Σ 325-2916 s, median ~1100 s; tests Σ 85-433 s, median ~190 s. Import is ~5.8x test time.
The #545 nolock log named in the goal was killed at ~305 s before its summary; its locked rerun (03-head-suite.log)
shows 570.9 s wall, import 1569 s, tests 235 s, 2381 pass / 1 xfail / 1 skip.

## Full-suite A/B (in progress)

Scratch worktree `/tmp/sib-1214/wt` at fa49b0e. Variants (configs in `/tmp/sib-1214/wt/vc.*.ts`):
- base: repo vitest.config.ts
- c2x: deps.optimizer.ssr include shared + sdk, cold cacheDir per run
- b: resolve.alias `^@percolatorct/shared$` -> tests/helpers/sharedStub.ts (barrel minus dist/sentry.js)
- cb: c2x + b

Each run: `vitest run --config <cfg> --maxWorkers=4 --testTimeout=60000` + json + per-file diag reporter, under `with-lock both`.
