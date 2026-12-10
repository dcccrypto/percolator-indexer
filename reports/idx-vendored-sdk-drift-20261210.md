# Indexer vendored SDK vs SDK d6d6c1b: decode differential (J-20261210-IDX-DIFF-REPORT-VENDOREDSDKDRIFT)

2026-12-10. Indexer feat/v22-indexer 9d8a905. Report only, no PR, no change to package.json or the tarball.

## Result

**The indexer writes the same numbers with either SDK.** Across 1,740 recorded inputs and 40,000 fuzzed buffers there is
exactly one difference: `parseAssetOracleProfileV17` returns one extra field, `auxRentMarker`. SDK d6d6c1b
agrees with the program on that field, and the indexer never reads it. No decode bug was proven, so no PR.

## What was compared

| side | what | dist/index.js sha1 |
|---|---|---|
| A | `vendor/percolatorct-sdk-9.0.0-candidate.tgz` as installed (pnpm 10, frozen lockfile) | 8ad68174… = `git show a980519:dist/index.js` (SDK #752 layout-4107 pin; vendored by dcbcf41) |
| B | SDK feat/v22-sdk-growth d6d6c1b, fresh `tsup` build in /tmp/idxsdkdiff-1210/sdk-d6d6 | 0cbb201d… = committed d6d6c1b dist (so the committed dist is fresh) |

a980519..d6d6c1b is 24 commits and 18 src files. SDK branch head is now 8b1aa69, with **0 src changes** after d6d6c1b,
so the result holds for the head too.

Harness: two copies of the indexer tree at 9d8a905 (`git archive`). idxA uses the worktree node_modules; idxB uses the
same symlinks except `@percolatorct/sdk`, which points at the d6d6 build. Each copy runs the real `src/` decoders
plus the SDK exports the indexer calls. Scripts are in `idx-vendored-sdk-drift-20261210/scripts/`
(setup-copies.sh, decode.mts, fuzz.mts, compare-exports.mjs, diff-decode.mjs, diff-fuzz.mjs).

## 1. Imported symbols (git grep '@percolatorct/sdk' src)

There are 53 imported names: 42 values and 11 types. The full list with the files that import each one is in `imports.txt`.

Values: ACCOUNTS_{BOND_DEPOSIT, BOND_EXECUTE_WITHDRAW, BOND_REQUEST_WITHDRAW, EVICT_PREFIX, INIT_INSURANCE_UNITS,
INSURANCE_BACKSTOP_DRAW, RESCUE_DEPOSIT, SETTLE_HOLDING_RENT, SWEEP_BAND_DUST_LEG}_V22, ACCOUNT_KIND, BackstopMode, IX_TAG,
IX_TAG_P2B, IX_TAG_V22, LAYOUTS_BY_VERSION, LAYOUT_V21, LAYOUT_V22, LAYOUT_V22_VARIANT_B, LAYOUT_V22_VARIANT_C,
MARKET_MODE_V18, SAME_VERSION_MARKET_ROWS, UnknownLayoutError, V17_ASSET_ORACLE_PROFILE_LEN, V17_HEADER_LEN,
V17_WRAPPER_CONFIG_LEN, WRAPPER_ACCOUNT_MAGIC, detectDexType, detectSlabLayout, discoverMarkets, getMarketsByAddress,
isV17Account, lotExpOfMarketV22, parseAssetOracleProfileV17, parseDexPool, parseEngine, parsePortfolioV17,
parseWrapperConfigV17, portfolioFilterForLayout, readWrapperHeader, resolveLayout, resolveMarketGeometry,
resolvePortfolioLayout.

Types: AccountSpec, DiscoveredMarket, EngineState, InsuranceFund, LayoutTable, MarketConfig, MarketGeometry,
PortfolioLegV17, PortfolioV17, RiskParams, SlabHeader.

Static export diff (`export-diff.out`): 39 of 42 values are identical: same leaf values for constants, same source text for
functions. The exceptions:
- `IX_TAG` adds `CloseRecoveryLegAtMark: 130`. No indexer code reads that key, and none iterates IX_TAG.
- `parseAssetOracleProfileV17` source changed: it adds `auxRentMarker`.
- `parsePortfolioV17` and `parseWrapperConfigV17` text differs only because the bundler renamed `PublicKey14` to `PublicKey15`.

## 2. Recorded inputs: per symbol

The same 1,740 input keys run on both sides (`decode-diff.out`):

| input set | count |
|---|---|
| market/portfolio fixtures (v22-markets-20261120, rs1-resolved, v22-multiasset-20261124, v18-market-link, sdk/*) | 9 accounts |
| recorded devnet gPA, wrapper 6kpg2wi7… @ slot 525,544,627 (from the 2026-11-23 harness) | 588 accounts |
| bench/fixtures/v22-6markets-20261113.json.gz txs | 167 txs |
| tests/fixtures tradecpi + lp-vault + synth-sweep | 16 txs |
| scratch-idx-replay recorded devnet txs | 950 txs |
| v22-fill-events doc example tokens | 5 |
| discovery: discoverV17Markets full/light, sdk discoverMarkets, sdk getMarketsByAddress | 4 |

Per account, the harness ran sdk resolveLayout, detectSlabLayout, resolveMarketGeometry, parseWrapperConfigV17, parseEngine,
isV17Account, resolvePortfolioLayout and parsePortfolioV17 (resolveLayout returns a layout on 592 of 597 accounts). For every asset slot (`slotCount`; 131 asset rows on 85 market accounts) it also ran parseAssetOracleProfileV17 at the slot's oracle-profile offset and lotExpOfMarketV22.
It also ran the indexer's own readers: readMarketGroupFields, isMarketResolved, readMarkEwmaE6,
v17InitialMarginBps, noteMarketLayout, readAssetEffectivePriceE6, lotExpOfSlabData and decodePortfolio. Per tx, it ran
parsePercolatorFills, parsePercolatorLiquidations, decodeV22Events, decodeV22LogEvents and parseLiquidation (247 fills, 32
v22_events rows and 249 log rows on each side).

**Mismatches: 79 of 1,740 inputs (8 fixture accounts + 71 devnet accounts). All of them are the new `auxRentMarker` field: 125 decoded
profiles, 3 leaves each.** On every recorded profile it reads `{insUnitsOpen:false, lpVaultRegistryOpen:false,
creatorFeePayeeOpen:0}`. Fills, liquidations, v22 events, log events, fees, lot_exp, mark/effective prices, market rows and
discovery output: **0 mismatches**.

## 3. Fuzzed inputs: 2,000 per decoder

The fuzz is seeded (xorshift, seed 0x1210d6d6) and both sides get byte-identical inputs. Each case is either random bytes, a
body mutation of a real account, an any-byte mutation, a truncation, or an extension. The seed corpus is the real accounts above, plus
disc-20-stamped copies of the disc-19 portfolios so the portfolio decode path is actually reached (`fuzz-diff.out`):

| decoder | inputs | mismatches | throws (A = B) | non-throw |
|---|---|---|---|---|
| detectSlabLayout | 2000 | 0 | 0 | 2000 |
| resolveLayout | 2000 | 0 | 312 | 1688 |
| resolveMarketGeometry | 2000 | 0 | 720 | 1280 |
| resolvePortfolioLayout | 2000 | 0 | 1081 | 919 |
| readWrapperHeader | 2000 | 0 | 10 | 1990 |
| isV17Account | 2000 | 0 | 0 | 2000 |
| parseEngine | 2000 | 0 | 2000 | 0 (see limits) |
| parseWrapperConfigV17 | 2000 | 0 | 30 | 1970 |
| **parseAssetOracleProfileV17** | 2000 | **1883** | 117 | 1883 |
| parseAssetOracleProfileV17 minus `auxRentMarker` | 2000 | 0 | 117 | 1883 |
| parseAssetOracleProfileV17, the 3 fields the indexer reads | 2000 | 0 | 117 | 1883 |
| lotExpOfMarketV22 (assets 0-3) | 2000 | 0 | 0 | 2000 |
| parsePortfolioV17 | 2000 | 0 | 1113 | 887 |
| detectDexType | 2000 | 0 | 0 | 2000 |
| parseDexPool | 2000 | 0 | 528 | 1472 |
| indexer decodeV22Events (random ix) | 2000 | 0 | 0 | 2000 |
| indexer parseLiquidation (random ix) | 2000 | 0 | 0 | 2000 |
| indexer unwrapEvictAndTradeIx (random ix) | 2000 | 0 | 0 | 2000 |
| indexer decodeFillEventToken | 2000 | 0 | 0 | 2000 |

The three profile rows use the same 2,000 inputs (same seed). Each profile is read at `slotOff(0) + wrapperSlot.oracleProfile`.
All 1,883 mismatches are exactly the non-throwing cases. Removing `auxRentMarker` brings the count to 0, so no other field
and no throw/no-throw outcome differs.

## 4. Which side matches the program (percolator-prog c7442467)

| symbol | mismatch | A (vendored a980519) | B (d6d6c1b) | program c7442467 | agrees |
|---|---|---|---|---|---|
| parseAssetOracleProfileV17 | `auxRentMarker` at profile +488..+493 | skips bytes [488,496) as "`_padding2`, always zero" | byte 488 bit 0 = insUnitsOpen, bit 1 = lpVaultRegistryOpen, u32 LE at 489 = creatorFeePayeeOpen | `src/v16_program.rs:3101-3109` (`_padding2` stores the aux-rent marker on asset 0); `:4961-4987` (`AuxRentMarker`, bits 0/1, `u32::from_le_bytes(b[1..5])`) | **B** |
| IX_TAG (static) | `CloseRecoveryLegAtMark: 130` | absent | 130 | `src/v16_program.rs:701` and `src/fill_events_v22.rs:48`, `TAG_CLOSE_RECOVERY_LEG_AT_MARK = 130` | **B** (unread by the indexer) |

The indexer reads only `oracleAuthority`, `oracleTargetPriceE6` and `markEwmaE6` from the profile
(`src/services/StatsCollector.ts:78-80`, `src/v17/discovery.ts:203-205`, `src/layout/resolve.ts:183`). No code spreads or
serializes the whole profile, so `auxRentMarker` never reaches a DB row.

## 5. Is the indexer writing different numbers than the current SDK would?

**No.** Trades, fees, liquidations, v22 events, lot_exp, prices and market rows are identical on every recorded input
(0 of 1,133 txs, 0 of 588 accounts outside the unread field) and on 2,000 fuzzed inputs per decoder.

## Out of scope but noticed (not an SDK-version difference)

- The indexer's own fill-event decoder has no REDUCE reason 9 (`src/parsers/v22FillEvents.ts:52-65`). The program emits it from tag 130
  (`fill_events_v22.rs:76` `REASON_CLOSE_RECOVERY_LEG = 9`, emitted at `v16_program.rs:20497`). SDK d6d6c1b's
  `decodeWrapperEventV22` accepts reason 9, but the indexer does not import that decoder, so re-vendoring changes nothing. A tag-130
  REDUCE event would be skipped as `unknown_reason`. This is already recorded as G3 in the v2.2 liquidation signal report. It
  needs its own indexer fix, not a re-vendor.
- The recorded devnet portfolios (211, from 2026-11-23) carry provenance disc 19, and **both** SDK copies pin disc 20.
  resolvePortfolioLayout and parsePortfolioV17 therefore refuse all of them on both sides, which is why the fuzz stamps disc 20.
  Devnet was not re-read in this job (no RPC used).

## Limits

- `parseEngine` throws "invalid slab magic" on every v2.2 input. It is a legacy-slab parser, and the corpus has no legacy slab, so only
  the throw path is compared. Its source text is identical on both sides.
- The fake connection returns no `space` for sliced accounts. As a result, light discovery and sdk `discoverMarkets` return 0 markets on
  both sides here, so this harness does not exercise them. Full discovery (71) and `getMarketsByAddress` (71) are identical.
- Recorded inputs cover the asset slots that actually exist: 131 rows, of which only the 5 multi-asset fixture markets
  have more than one slot. lotExpOfMarketV22 is also fuzzed for assets 0-3.
- Review round 1 (fresh claude-reviewer) found three harness gaps: resolveLayout was called without opts, the per-asset loop
  read a missing field, and the profile rows used different seeds. All three were fixed and the harness was rerun; the
  numbers above are from the rerun.
