# percolator-indexer ci.yml: is the 15-minute limit blocking merges? (2026-12-11)

Report only, no PR. Base feat/v22-indexer tip e20008f; gh data snapshot 2026-12-11 03:20 UTC (the base has moved on since:
#480 merged, and more PRs have opened). Data: `gh run list --workflow ci.yml --created '>=2026-11-27'`
plus `gh run view --json jobs` for every run (raw JSON in `data/`, stats in `stats.py`).

## Verdict

No. Real GitHub CI runs the full suite in **45 s median, 63 s max**. The whole build-and-test job takes **60 s median, 81 s max**,
which is 9 % of the 15-minute limit. Over 14 days there were **0 timeouts and 0 cancellations**. The 714 / 1,062 / 1,367 s numbers
come from merge-gate runs on the Mac mini under heavy load. Their cumulative `import` time is 1,719–3,393 s, against 61–105 s on
GitHub, so they measure host contention, not CI.

The real liveness blocker is different: **38 of the 41 open PRs into feat/v22-indexer have never had a CI run.**
Their last push (2026-11-16 .. 12-07) came before #477 (2026-12-08 04:18) added feat/v22-indexer to the triggers. A PR gets
a check only on its next `synchronize`/`reopened` event. 7 of the 38 are also CONFLICTING (#342 #357 #375 #387 #389 #396 #451).

## 14-day runs (2026-11-27 .. 2026-12-11)

Update 04:14 UTC: 10 more runs since the snapshot (03:20–03:59; 9 PR, 1 push after #480 merged). All 10 succeeded, with run wall
88–143 s, so the picture is unchanged. They are not in the tables.

All 11 runs in the snapshot are from 2026-12-08 onward. Before #477 the workflow ran only for main, and the last main run was 2026-11-13.

| conclusion | count | event split |
|---|---|---|
| success | 9 | 6 pull_request, 3 push (feat/v22-indexer) |
| failure | 2 | 2 pull_request |
| cancelled | 0 | |
| timed_out (15-min) | 0 | |

Failures (both real, neither a timeout):

| run | step | cause | build-and-test job |
|---|---|---|---|
| 47983779143 (#477 first push) | `pnpm audit --audit-level=high` | high advisory `ws` "memory exhaustion DoS via unbounded automatic pong"; fixed in the next push | 13 s |
| 48003928379 (#478 first push) | `pnpm test` | `tests/lib/healthWiring.test.ts > #163: /health wiring > does not probe the RPC directly inside the handler` (the new /health/lag code tripped the static scan); 1 failed / 2364 passed, Duration 60.34 s | 80 s |

## Durations (n = 11 runs; p95 is linear-interpolated)

| job / step | n | median | p95 | max |
|---|---|---|---|---|
| **run wall (created to updated)** | 11 | 108 s | 137 s | 142 s |
| **build-and-test** | 11 | 60 s | 80 s | 81 s |
| checkout | 11 | 1 s | 3 s | 4 s |
| pnpm/action-setup | 11 | 1 s | 2 s | 2 s |
| setup-node (pnpm cache) | 11 | 3 s | 6 s | 7 s |
| pnpm install --frozen-lockfile | 11 | 1 s | 4 s | 7 s |
| pnpm audit --audit-level=high | 11 | 1 s | 1 s | 1 s |
| pnpm build (ran) | 10 | 3 s | 5 s | 5 s |
| **pnpm test** (ran) | 10 | 45 s | 63 s | 63 s |
| **docker** (9 ran, 2 skipped after a failed build-and-test) | 9 | 42 s | 51 s | 52 s |
| Build Docker image | 9 | 37 s | 44 s | 46 s |
| 2 docker-run asserts (sum) | 9 | 2 s | 3 s | 3 s |

vitest's own `Duration` on CI: 40.0 s (#482), 46.8 s (#479 PR), 61.9 s (#481), 62.0 s (tip push e20008f: 196 files
passed, 1 skipped). Runner: ubuntu-latest, 4 vCPU (public repo), default vitest pool (no --maxWorkers).

## Local wall time, CI command, clean checkout of e20008f

Scripts: `ci-local.sh`, `ci-local-pre.sh` and `ci-local-test.sh` in this folder. The source is the same as e20008f; the
worktree head is the report commit. Mac mini (14 cores), shared with other jobs.

| step (ci.yml order) | local wall | load avg (1m) | GitHub median / max |
|---|---|---|---|
| pnpm install --frozen-lockfile (node_modules removed first) | 50 s | 21–29 | 1 s / 7 s (cache hit) |
| pnpm audit --audit-level=high | 38 s, exit 0 (1 low, 5 moderate) | 21–29 | 1 s / 1 s |
| pnpm build | 69 s, exit 0 | 21–29 | 3 s / 5 s |
| pnpm test (--maxWorkers=4 and =3) | **not run: full-suite lock blocked** | — | 45 s / 63 s |

The `pnpm test` step was not measured. The job rules require the full suite to run under `with-lock both`, and both attempts
exited 75: 40 min wait at 03:21–04:01 and 25 min wait at 04:03–04:28. Both times the lock was held by merge-gate
percolator-launch#3865 head-suite, which had held it since 02:16 UTC. The 1-minute load average reached 137 during the wait,
so even an unlocked run would only have measured contention again, as the gate numbers do. This step is left to the merge gate
or a later quiet run. The GitHub step times above are the authoritative CI number. With the local setup steps 10–30x slower
than GitHub under this load, the gate's 714–1,367 s suite is consistent with GitHub's 45–63 s times a similar factor.

## Why the gate numbers are so large

| source | vitest Duration | import (cumulative) | tests (cumulative) | result |
|---|---|---|---|---|
| gate pr423 02-head-suite (12-08) | 714 s | 1,719 s | 417 s | 3 failed |
| gate pr481 03-head-suite (12-10) | 1,062 s | 3,212 s | 477 s | 5 failed |
| gate pr350 03-head-suite (12-08) | 1,367 s | 3,393 s | 698 s | 2 failed |
| GitHub CI tip push (12-11) | 62 s | 105 s | 45 s | 0 failed |

The gate runs `vitest run --maxWorkers=4 --testTimeout=60000` on a 14-core host while other jobs run at the same time
(load average 23–33 when this report was written). Module import is 16–32x slower there, and test time 9–15x. The
gate's failures under that load are timing flakes, so the gate number should not be used to size the CI timeout.

## Recommendation (not applied)

1. **Keep the 15-minute limit as it is, and do not shard.** The worst real job is 81 s, so 15 min leaves about 11x headroom.
   Sharding could save at most part of the 45 s test step per PR, and each extra runner pays a setup cost (checkout+setup+install median 6 s, p95 15 s) plus its own vitest import time (61–105 s cumulative). Not measured; not worth it at this size. Revisit when
   p95 build-and-test goes over 7.5 min (50 % of the limit). Re-measure with the stats.py command in this folder.
   If a tighter guard against hung tests is wanted, `timeout-minutes: 10` is still 7x the observed max. That is optional;
   the gain is small.
2. **The real merge-liveness fix is to give the 38 no-CI PRs a CI run.** For the 31 mergeable ones, a close/reopen
   (`pull_request: reopened`; the `on:` block has no `types:`, so the defaults apply) or a base-merge push is enough.
   The 7 CONFLICTING ones need a base-merge push that resolves the conflict, because GitHub builds no merge ref for a
   conflicting PR, so no `pull_request` run starts. The push or reopen must come from a user token, not `GITHUB_TOKEN`
   (events from GITHUB_TOKEN start no workflows). Until then "real CI green" cannot be checked for them. This needs no
   change to ci.yml.
3. Do not size CI from merge-gate suite times taken under machine load. Use `gh run view` step times.

## Reproduce

```
gh run list -R dcccrypto/percolator-indexer --workflow ci.yml --limit 400 --created '>=2026-11-27' \
  --json databaseId,conclusion,status,createdAt,updatedAt,startedAt,headBranch,event,headSha,displayTitle > runs.json
for id in $(jq -r '.[].databaseId' runs.json); do gh run view $id -R dcccrypto/percolator-indexer --json databaseId,jobs > job_$id.json; done
python3 stats.py   # job/step rows; its docker line counts the 2 skipped jobs, so the table uses the 9 that ran
```
Run wall and the "(ran)" rows were computed separately from runs.json/job JSON, excluding skipped steps and jobs.
