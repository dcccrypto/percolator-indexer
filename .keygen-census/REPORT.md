# Keygen call census: feat/v22-indexer d55fbca (= b9ad44d + #481)

Measured 2026-12-12 on the Mac mini (load average 23-35, with the launch#3867 merge gate running). No source or test edits.
d55fbca differs from b9ad44d only in tests/health-loop-progress.test.ts (#481).

## Method
- Static: `git grep` for `Keypair.generate` per test file, plus `pk()` calls in files that import `pk` from tests/helpers/v22Fixtures.ts (the helper is `Keypair.generate().publicKey`). Also grepped for nacl, @noble, `ed25519.` and `new Keypair(`: 0 hits in tests/ or src/.
- Dynamic: `.keygen-census/setup.ts` wraps `Keypair.generate`, `fromSeed` and `fromSecretKey` and logs calls, total ms, first-call ms and max ms per file. It is injected through `.keygen-census/vitest.census.config.ts` (the repo config plus a setup file).
- Run scope: the full suite under `with-lock both` was tried twice. Both attempts exited 75 because the lock was held by the merge gate for percolator-launch#3867, which had held it since 19:41: 10 min wait at 20:47, then a 50 min wait from 21:01 to 21:51. The census therefore ran on the 51 files that can reach keygen: every file with a static call site plus every importer of v22Fixtures (`with-lock slot`, `--maxWorkers=4`). Keygen exists only in test files and that one helper (src has 0 call sites), so this covers every keygen call the full suite would make. The 4 static hits that recorded 0 calls are comment-only, because those files were already converted (StatsCollector.behaviour, layout/portfolio, storedLegsPrefetch, txCacheFailedRead.killers).

## Totals (subset run: 51 files, 652/652 tests pass)
- 31 files call keygen: 1,214 calls, 17,986 ms of worker time.
- The first call in each file costs 14,773 ms (82%). That is the lazy ed25519 base-point precompute, paid once per isolated file. Each later call costs about 2.7 ms.
- Standalone node check (`runs/firstcall.txt`): first generate 147-372 ms, 50 more 47-148 ms, 50 fixed `new PublicKey(bytes)` 2-16 ms. A PDA derivation before the first generate does not warm it.

## Top 15 by keygen ms
| # | file | calls | keygen ms | first-call ms | open PR |
|---|---|---|---|---|---|
| 1 | tests/services/TradeIndexer.txCache.test.ts | 16 | 2023 | 1202 | |
| 2 | tests/v22-events-write-failure.test.ts | 2 | 1664 | 1664 | |
| 3 | tests/lpVault/decoder.test.ts | 464 | 1585 | 414 | #494 |
| 4 | tests/health-loop-progress.test.ts | 5 | 1245 | 1241 | |
| 5 | tests/services/v22LogEvents.test.ts | 1 | 1236 | 1236 | |
| 6 | tests/parsers/v22FillEvents.test.ts | 4 | 1089 | 1072 | |
| 7 | tests/bench/statsCollector.bench.test.ts | 550 | 810 | 176 | |
| 8 | tests/services/TradeIndexer.durableCursor.test.ts | 1 | 689 | 689 | |
| 9 | tests/services/EventStreamService.v22WriteFailed.killers.test.ts | 2 | 616 | 616 | |
| 10 | tests/services/EventStreamService.v22WriteFailed.test.ts | 2 | 603 | 590 | |
| 11 | tests/parsers/percolatorTxParser.base58Cache.test.ts | 2 | 552 | 528 | |
| 12 | tests/parsers/v22Events.differential.test.ts | 10 | 534 | 493 | |
| 13 | tests/lp-vault-chain.test.ts | 22 | 519 | 337 | |
| 14 | tests/parsers/evictTrade.cpi-evidence.test.ts | 7 | 505 | 434 | |
| 15 | tests/parsers/v22Events.test.ts | 11 | 502 | 471 | via v22Fixtures `pk` |

Only 1 of the top 15 (#494) is covered by an open PR. The full list of 31 files is in `runs/subset-table.txt`. Open PRs that remove keygen: #494 (lpVault/decoder), #506 (registrationSlice, rank 19), #518 (TradeIndexer.lifecycle, rank 21, and storedLegsPrefetch.killers, rank 27) and #482 (lp-vault-cost-basis-207, rank 16). Together they cover 5 files, 544 calls and 2,912 ms.

## Projected saving if the remaining 26 files used a shared fixed-key helper
- Remaining: 26 files, 670 calls, 15,074 ms of worker keygen time (13,216 ms of it first-call init).
- A fixed-key helper (counter bytes into `new PublicKey`) costs under 0.3 ms per file at this load. Saving is about 15.0 s of worker time, or about 3.8 s of wall time at `--maxWorkers=4`. The wall figure is an upper bound that assumes keygen is spread evenly across workers.
- The biggest single lever is to make `v22Fixtures.pk()` itself counter-based. That one-line helper change removes keygen from the 9 files that call `pk()` (layout/discovery, layout/resolve, v22Events x3, evictTrade.cpi-evidence, discovery-light-faults, MarketDiscovery.lightErr, registrationSlice) plus `buildPortfolio`'s default owner.
- Scale: all keygen (18.0 s) is 25% of the subset's summed test time (71.2 s) but only 3.4% of its import time (459.5 s).
- Caveat: the timings come from a host with load average 23-35. On an idle host or in GH CI the first-call init is about 150-370 ms, not 0.4-1.7 s, so the real saving there is about 3-5x smaller.

## Import vs tests share
- This run's Duration line (subset, with the census setup file): `Duration 194.63s (transform 40.29s, setup 100.64s, import 459.49s, tests 71.24s)`. Import is 86.6% of import+tests and tests are 13.4%. Setup is inflated because the census setup file imports @solana/web3.js in every file.
- Full-suite Duration: not measured. The lock was held by launch#3867 for over 2 h, so it is left to the merge gate. Earlier full runs pointed the same way: 4c17b26 collect 233 s vs test 81 s (suite-slowtail census), and gate import 863 s vs CI 99 s (optimizer A/B).
- Conclusion: keygen is a small share of gate time. The import cost of the `@percolatorct/shared` barrel and Sentry is still the main lever.
