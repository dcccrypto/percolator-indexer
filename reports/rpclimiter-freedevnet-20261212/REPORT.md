# rpcLimiter on free public devnet (fd753aa) — 2026-12-12/13

No src edits and no PR. Harness: `run.mts` (live), `sim.mts` (clock), `summarize.mjs`, `rpcLimiter.web3-hidden-429.test.ts` (proposed failing test). Scratch copy and raw JSON: `~/agent-work/scratch/rpclimiter-freedevnet-1212/out/{r1x,r2x,r05x}.json`.

## Setup (what is real)
- Endpoint: shared config's primary default is Helius devnet with a key from the environment. No key is set on this host, so the free fallback default `https://api.devnet.solana.com` (shared `fallbackRpcUrl`) was used. No keys were read or printed.
- Stack, all real code: shared `withRetry` (gSFA 3 retries, batches 2 retries) → `paceConnection`/`RpcLimiter` (minInterval 125 default per `indexerEnv.ts:28`, 62, 250) → web3 1.99 `Connection` built as in `rpcDeadline.ts:126` (`deadlineFetch`, 60 s) → counting fetch. Batches go through the real `fetchParsedTxsTolerant` (`getParsedTransactions` of 10, `TradeIndexer.ts:204`).
- Loop: the poll-pass shape (markets in sequence). Each of the 8 largest v2.2 program accounts (program 5NGgnU2j…) walks its history backwards, so every step is gSFA(50) plus 5 batches of 10, with the cursor committed only when the whole step succeeds. At t = 300 s, 60 concurrent unpaced gSFA calls are fired as a 429 burst. Each run lasts 10 min, and the runs were sequential (same IP).
- **Confound:** another agent job's devnet fetcher (`scratch-mfsdk/fetch.mjs`, pid 60060, not mine) shared this IP during the runs (`out/other-alive.log`, alive in every 10 s sample of r1x). Before the runs, public devnet already answered `getSlot` with 429 "Connection rate limits exceeded". These numbers are "free devnet from a shared IP", which is what the indexer gets on a shared host.

## Results per rate
| run | interval (target) | wall s | HTTP req / RPC calls | HTTP req/s | 429 (HTTP + in-body) | other err | wire p50/p95 ms (200 only) | logical calls ok/n, p50/p95 ms | tx fetched (tx/s) | limiter saw 429 | market steps ok/total | call-start gap p50 ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| r05x | 250 ms (4.0/s) | 626 | 363 / 3369 | 0.58 | 291 + 58 = 96.14% | 0 | gSFA 390/1240; batch -/- | gSFA 14/14 1253/4242; gPTs 0/84 | 0 (0/s) | 84 | 0/14 | 8547 |
| r1x | 125 ms (8.0/s) | 604 | 363 / 3351 | 0.6 | 311 + 39 = 96.42% | 0 | gSFA 452/577; batch -/- | gSFA 13/13 1121/8383; gPTs 0/78 | 0 (0/s) | 78 | 0/13 | 8436 |
| r2x | 62 ms (16.1/s) | 601 | 348 / 3165 | 0.58 | 282 + 53 = 96.26% | 0 | gSFA 447/631; batch -/- | gSFA 13/14 1074/8272; gPTs 0/78 | 0 (0/s) | 79 | 0/13 | 8521 |

All three runs: 0 tx/s. The 429 share (96.1–96.4%), HTTP req/s (0.58–0.60) and call-start gap (8.4–8.5 s) do not move with the interval.

Wire p50/p95 counts only clean 200 answers ("-" = none clean). A logical call is one limiter slot; web3's internal retries inside it are extra HTTP requests.

## Verdicts
**Does it back off on 429?** Not the limiter, in practice. The pace does slow, but web3 and withRetry do the slowing, not the limiter.
- web3 retries every HTTP 429 up to 5 times *inside* the paced call (500/1000/2000/4000 ms, `connection.ts` `too_many_requests_retries`). Those retries skip the limiter. At 1x, 272 web3 retries hit the wire unpaced (median 1.1 s apart), and 54 of 78 batch calls used all 5 attempts.
- The limiter saw 78 rate-limit errors against 350 wire 429s (22%). Its backoff (500 ms, push of the shared slot) applies only after web3 has given up.
- Idle time after a call ending in a limiter-level 429 was p50 1003 ms: withRetry's 1 s floor dominates the limiter's 500 ms. After a clean call it was 0 ms. The call-start gap p50 was 8.4 s against the configured 125 ms. The configured rate never binds on this endpoint: the loop spends its time in retry sleeps (0.6 HTTP req/s at an 8/s target).

**Fairness across markets:** no single market is starved. They all starve equally. Markets run in a fixed sequence, and a failed step holds that market's cursor and moves on (no skip, no reorder). At every rate every market got 1–2 steps and committed 0 (max no-progress = whole run for all 8). The 60-call burst at 300 s (60/60 answered 429) does not show in the buckets because the loop was already at ~96% 429. A burst cannot pin one market, because the order is fixed and every market gets its turn after each step. Uneven luck within one run would show in `markets[].fail`. It did not: 1–2 failures each.

**Clock-step guard (`sim.mts`, real RpcLimiter, fake mono/wall clocks, 80 ms calls, 125 ms interval):**

| scenario | callers | min gap | max starts in 1 s (cap 8) | max stall |
|---|---|---|---|---|
| baseline | 1 / 4 | 125 / 125 | 8 / 8 | 125 |
| +60 s wall jump (machine sleep), timers paused | 1 / 4 | 80 / 45 | 9 / 12 | 125 |
| +60 s wall jump, timers advance | 1 / 4 | 125 / 125 | 8 / 8 | 125 (excl. the sleep) |
| −60 s NTP step | 1 / 4 | 125 / 125 | 8 / 8 | 205 |

The guard holds: a backward step costs at most one extra call time, never a 60 s stall. A forward jump with paused timers lets reserved-but-sleeping callers overlap new ones for about 1 s (12 starts in 1 s with 4 callers, 9 with 1). That overshoot is bounded and one-off. TradeIndexer has one caller in flight (sequential poll and prefetch), so live impact is at most one early call. Not a bug. The live jump run (`jump1x`) was stopped unrun (over budget). The sim covers it.

## Recommended rate
**None of 62/125/250 ms gets under 1% 429** on free public devnet from this host, and tx/s does not depend on the setting: 0 tx fetched at every rate, because the loop never gets past the batch fetch. The interval is not what limits throughput here. What limits it:
1. One limiter slot is one *logical* call, but `getParsedTransactions(10)` is a JSON-RPC batch of 10 `getTransaction`. Devnet counts it as 10 calls against its per-method limit (`TradeIndexer.ts:204` TX_BATCH_SIZE 10, `rpcLimiter.ts:92` PACED list). At 125 ms that allows up to 80 getTransaction/s on the wire.
2. The hidden web3 retries above.

Recommendation: keep `TRADE_RPC_MIN_INTERVAL_MS=125` (the default; the setting makes no measurable difference here). For a free endpoint, set `INDEXER_TX_BATCH_SIZE=1` plus ≥250 ms. That is ASSUMED, not measured (no time left in this run), and is the first thing to measure next.

## Liveness bugs (file:line, proposed failing test)
1. **L1 — the limiter is blind to most 429s.** At `src/lib/rpcDeadline.ts:126-130` (and shared `rpc-client.js:73/78`) the Connection is built without `disableRetryOnRateLimit: true`. web3 absorbs HTTP 429 with up to 4 unpaced retries, so the guarantee in `rpcLimiter.ts:6-7` ("one 429 slows the whole indexer down") fails for ~78% of 429s. Test: `rpcLimiter.web3-hidden-429.test.ts` (local 429-once server, same Connection construction). It **fails on fd753aa**: `limiter.rateLimited` expected 1, received 0 (line 49). Fix: pass `disableRetryOnRateLimit: true` in `withDeadlineFetch` and let the limiter + withRetry own 429s. `rpcLimiter.ts:45` sets `maxRateLimitRetries: 1` assuming web3 retries; re-tune it to about 3 with the fix.
2. **L2 — pacing ignores batch weight.** At `src/lib/rpcLimiter.ts:92-101` a `getParsedTransactions(sigs)` takes one slot regardless of `sigs.length`. Proposed test: with minInterval 125 and a fake clock, two `paced.getParsedTransactions(10 sigs)` calls should start ≥ 10×125 ms apart (today 125 ms). Fix: `limiter.run(fn, retries, weight = sigs.length)` reserving `weight × minInterval`.
Both need src edits in files touched by open PRs, so they go to a fix job.
