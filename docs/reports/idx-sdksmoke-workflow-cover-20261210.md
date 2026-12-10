# sdk-smoke.yml: what it covers (feat/v22-indexer 9d8a905), 2026-12-10

Job J-20261210-IDX-REPORT-SDKSMOKEWORKFLOWCOVER. Report only, no PR. Harness: /tmp/sdksmoke-1210/scripts (mk-tarballs.sh, mk-copy.sh, run-smoke.sh, run-fillpath.sh). Raw results: /tmp/sdksmoke-1210/out.

## Verdict
Recommendation: **drop the nightly workflow on v2.2, and keep tests/sdk-smoke.test.ts as a plain test.** On v2.2 the workflow never runs. If it did run, it would test npm 6.0.0 rather than the shipped tarball, and it would fail 6 of 23 tests. It cannot see a change to any decoder the indexer depends on. ci.yml already runs the same test file against the vendored tarball through `pnpm test` on every v2.2 push and PR (#477). That suite (not the smoke) is what catches SDK drift.

## 1. Triggers, command, SDK source
- Triggers: `schedule` cron `0 6 * * *`, `workflow_dispatch` (input `sdk_version`) and `repository_dispatch` type `sdk-published`. There are no branch filters, but GitHub runs `schedule` only from the default branch (main). No SDK workflow sends `sdk-published` (see the 2026-11-22 report).
- Steps: check out the indexer, then check out `dcccrypto/percolator-sdk@main` into `../percolator-sdk`. This step is left over from main's old `file:../percolator-sdk`, and v2.2 never reads that checkout. Then `pnpm install --frozen-lockfile`, then `pnpm add @percolatorct/sdk@$VERSION`, then a version check, then `pnpm vitest run tests/sdk-smoke.test.ts`.
- SDK installed: **npm `@percolatorct/sdk@6.0.0`** (env `SDK_VERSION`). The `pnpm add` step replaces whatever the lockfile resolved. On v2.2 the lockfile resolves `file:vendor/percolatorct-sdk-9.0.0-candidate.tgz` (sha1 8f91ed54…, dist/index.js sha1 8ad68174…), which is what ships. So the workflow does not test the shipped SDK.
- main (where it actually runs) has `"@percolatorct/sdk": "^8.0.0"` and an older 17-test copy of the test file. v2.2 has 23 tests, with 6 added by #435/dcbcf41 to pin LAYOUT_V22 at variant D (disc 20, group 790, vault +317, portfolio 10,607) plus variant B.

## 2. Last 20 runs (gh run list --workflow sdk-smoke.yml)
All 20 are `main` / `schedule` / `success` at head 2182e73, from 2026-11-19 to 2026-12-09 19:30 UTC (one run per day; there was none on 12-01). The last run, 48386794435, logged `+ @percolatorct/sdk 6.0.0`, `Installed: 6.0.0`, `Tests 17 passed (17)` and `Duration 316ms`.
All 236 runs ever: 233 on main (119 schedule failures 2026-04-20..08-16, 114 schedule successes 08-17..12-09, 1 dispatch success) and 2 dispatch failures on `fix/indexer-sdk-smoke-pnpm-add-flag`. **It has never run on feat/v22-indexer (0/236).**

## 3. Local run (git archive of 9d8a905, pnpm@10)
| copy | SDK | smoke result | wall |
|---|---|---|---|
| vend | vendored tgz (frozen lockfile, = what ships) | 23/23 | 25.9 s (vitest file time 29 ms) |
| npm6 | frozen install, then `pnpm add @percolatorct/sdk@6.0.0` (= the workflow's steps on v2.2) | **17/23, rc 1**: all 6 LAYOUT_V22 pins fail (6.0.0 has no LAYOUT_V22) | 22.7 s |
| base | re-packed vendored tgz via `file:` (control) | 23/23, dist sha identical | 20.9 s |

Wall time is almost all npx/pnpm/vitest start-up at load 13-19. The tests themselves take about 29 ms.
What it exercises: 23 tests with 39 `expect` calls. 14 runtime imports: IX_TAG, detectSlabLayout, parseEngine, parseConfig, parseParams, parseAllAccounts, detectDexType, parseDexPool, discoverMarkets, SLAB_TIERS_V12_17, LAYOUT_V21, LAYOUT_V22, LAYOUT_V22_VARIANT_B and LAYOUTS_BY_VERSION, plus 4 type-only imports.
- 4 IX_TAG constants (KeeperCrank 5, LiquidateAtOracle 7, ExecuteAdl 101, >=10 keys). The indexer's fill path reads none of these 4.
- detectSlabLayout on lengths 0, 1, 96,784 and the first v12.17 tier. These are v12 slabs, not v2.2.
- 7 `typeof === "function"` checks. No function is called with data.
- 6 v2.2 layout-constant pins.
- **Never calls a decoder on bytes.** src imports 53 SDK names. 42 of them are runtime values (the other 11 are types), and the smoke checks only 10 of those 42. The 32 it misses include IX_TAG_V22, IX_TAG_P2B, resolveLayout, resolveMarketGeometry, resolvePortfolioLayout, lotExpOfMarketV22, SAME_VERSION_MARKET_ROWS, LAYOUT_V22_VARIANT_C, parsePortfolioV17, parseWrapperConfigV17, parseAssetOracleProfileV17, readWrapperHeader, portfolioFilterForLayout, getMarketsByAddress, isV17Account, ACCOUNT_KIND, UnknownLayoutError and 9 ACCOUNTS_*_V22 specs. Several of these are on the money path (lot scaling, market geometry, fill tag sets).

## 4. Drift detection with scratch tarballs (one-line edits to dist/index.js, installed via `file:`)
| tamper | change | smoke | indexer's own tests |
|---|---|---|---|
| T1 (the goal's case) | SDK FILL decoder `decodeTxEventsV22` record `priceE6: u64(b, o+43)` -> `o+51` | **23/23 pass (blind)** | 10 fill-path files 137/137 pass |
| T2 (control: a fill-path value the indexer reads) | `IX_TAG_V22.EvictAndTradeCpi` 119 -> 120 | **23/23 pass (blind)** | 131/137: 6 fail (evict119-tradecpi-wiring x3, webhook.evict119.killers x2, v22FillEvents tag-set x1) |
| T3 (a decoder the indexer depends on) | `lotExpOfMarketV22` reads `profileLotExp + 1` | **23/23 pass (blind)** | lotScale{,-badSlot,-coldCache-webhook} 6/14: 8 fail |

- T1 shows why both rows pass. The indexer does not use the SDK's FILL decoder at all, because it decodes FILL with its own `src/parsers/v22FillEvents.ts:280 decodeFillEventBytes`. A changed SDK fill-event offset therefore cannot reach indexed data. That missing link is the real finding: the SDK and indexer decoders can drift apart silently, and spotting that is the job of IDX-DIFF-REPORT-VENDOREDSDKDRIFT, not this report.
- T2 and T3 change SDK outputs the indexer does depend on. The smoke passed both unchanged, while the regular suite (which ci.yml now runs on v2.2) caught them.

## Recommendation (no change made)
Drop `sdk-smoke.yml` from v2.2. If main still needs it, keep it there or fix it on main separately. The reasons:
1. It never runs on v2.2.
2. Its one job is to override the shipped tarball with npm 6.0.0, which would turn it red today (17/23).
3. Its checks are export presence and constants. The test file already runs against the real tarball in `pnpm test` (ci.yml, v2.2 push/PR).

If the team wants to keep the workflow, the minimum fix is:
- remove the `pnpm add` override (or default to the vendored tarball) and the sibling SDK checkout;
- add import checks for the 32 src runtime symbols it does not import;
- add one real-bytes call each to lotExpOfMarketV22, resolveMarketGeometry and IX_TAG_V22 fill tags.

Even with that fix, the full suite remains the better drift guard: a re-vendor PR runs it in CI.
