# IDX-DIFF-REPORT-TXPARSERREFDEVNET: reference parser vs live parser on real v2.2 devnet txs

Job J-20261211-IDX-DIFF-REPORT-TXPARSERREFDEVNET, 2026-12-11. Indexer `feat/v22-indexer` e20008f. Report only, no PR.

## Verdict

**Done. 0 mismatches between `tests/parsers/percolatorTxParser.reference.ts` and `src/parsers/percolatorTxParser.ts`, on every field.** I ran both parsers on 1,396 real devnet txs: 656 on the live rc23-line wrapper 5NGgnU2j and 740 on the retired wrapper 6kpg2wi7. Neither parser has a bug that the other lacks, so no PR is opened.

The chain does disagree with the parser in three places. Both parsers give the same output in all three, and all three are already known:

| class | count | which side is right | stored-data impact | owner |
|---|---|---|---|---|
| fee: `computeFeeUsd(size, price, feeBps)` vs FILL `fee_atoms` | 123/123 legs (5NGg), 714/718 (6kpg) | **the chain.** `feeBps` on the wire is the taker's fee cap, not the fee charged | parser fee $121.55 vs chain $49.91 on 5NGg (2.4x); $2,869.89 vs $964.10 on 6kpg | open #388 (not touched) |
| size: zero-fill legs (FILL `executed_q` 0, flags 0x0c) | 0 (5NGg), 4 (6kpg) | **the chain.** The parser size is the requested size by design (`ParsedFill.sizeAbs` doc) | a phantom row only when the matcher-context read can't prove exec 0 | open #388 |
| liquidation: `parsePercolatorLiquidations` vs REDUCE reason 3 | 0 of 25 (5NGg), 0 of 8 (6kpg) | **the chain.** The legacy marker function never fires on v2.2 | **none.** The indexer's real path (`decodeV22LogEvents` → `liquidationMarkers`) gave 25/25 and 8/8, exact on slab, portfolio and asset | known LIQREAL-1 (stale code, not a money bug) |

Everything else matched the chain on every leg: slab, trader, taker portfolio, asset_index, side, requested size, booked price, and executed size where it is proven. Failed txs gave 0 fills on both sides (50/50 on 5NGg, 3/3 on 6kpg), and none of them carried a wrapper event.

## Data (read-only, public devnet RPC)

The live v2.2 devnet wrapper is **5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe** (build 30081c90, rc23 line). 6kpg2wi7… has been idle since slot 521,701,960.

| set | source | txs | failed | slots | time (UTC) |
|---|---|---|---|---|---|
| A. fresh 5NGg pull (this job) | newest 3,000 wrapper sigs → newest 260 + all 40 failed; newest 1,000 sigs of its matcher DfTxJUT5… → 110 ok + 10 failed | **415** (jsonParsed) | 50 | 531,104,766 – 531,765,453 | 2026-12-09 07:14 – 2026-12-11 03:18 |
| B. 5NGg Dec-9 cache (IDX-REPORT-V22LIQUIDATIONSIGNAL/data/tx) | liquidation sample, raw `json` encoding normalised to the jsonParsed instruction shape | 241 | 0 | 531,186,384 – 531,275,869 | 2026-12-09 12:40 – 18:38 |
| C. 6kpg complete fill history (idx-trader-netpos-vs-chain corpus) | every TradeCpi ever + liq cranks + tag 44 | 740 | 3 | 509,432,357 – 518,854,369 | 2026-10-10 – 2026-11-05 |

RPC cost for this job: 3 getSignaturesForAddress calls plus 628 getTransaction calls, of which 267 were 429 retries (`data/rpc-calls.json`). Every tx is a legacy message: there are no v0/ALT txs.

5NGg (A+B) tag census, by tx kind:
- 259 crank
- 147 PushAuthMark
- 94 crank+TradeCpi+PushAuthMark
- 55 crank+PushAuthMark
- 20 crank+TradeCpi
- 7 TradeCpi
- 4 Deposit+crank
- 1 Deposit+crank+TradeCpi
- 1 InitPortfolio+Deposit+TradeCpi
- 2 Withdraw+crank
- 6 ClaimQueuedWithdrawal
- 1 CancelQueuedWithdrawal
- 4 LpVaultCrankFees
- 5 CreateLpVault+InitSharedVault
- failed: 40 crank (Custom 22), 7 TradeCpi, 2 crank+TradeCpi+PushAuthMark, 1 crank+TradeCpi

6kpg adds 80 Deposit, 22 ClaimQueuedWithdrawal and 8 RebalanceReduce (tag 44).

**Coverage gaps (devnet has none of these):**
- No multi-asset trade. Every one of the 841 real FILL records is asset 0, on 5 markets (5NGg) and 7 markets (6kpg).
- No BatchTradeCpi/66/67, no tag 6, no tag 119.

So the multi-asset and batch decode paths are compared only on the hand-built fixtures, as before.

## Method

The harness is `diffref2.test.ts`, run through `run.sh <wt> <out.json> [NEG]`. It extends the 11-23 `idx-diff-reference-vs-live` harness. For each tx:

1. **Ref vs live, per field.** Both modules' `parsePercolatorFills` and `parsePercolatorLiquidations` run on the tx with `programIds=[wrapper]`. The fills are compared index by index:
   - size = `sizeAbs`
   - price = `priceE6` + the full `cpi` evidence (booked price, reqSize, return data)
   - fee = `feeBps`
   - side
   - asset_index
   - account = trader, slab, programId
   - other = legPos, rebalance flag, liquidation markers
   - count

   Also checked: the same tx with every key as a web3 `PublicKey` (poll shape), and `decodeV18SingleFill` / `decodeV18BatchLegs` / `decodeRebalanceReduce` on all 1,259 + 1,852 real wrapper instructions.
2. **Each side vs the chain.** The wrapper FILL/REDUCE `Program data:` events are attributed per top-level ix (`attributeWrapperTokens` + `decodeFillEventToken`). For every fill I checked:
   - slab == FILL market
   - trader == ix acct[0], and ix acct[2] == FILL taker
   - asset == FILL asset
   - side == sign(requested_q)
   - size == |requested_q|
   - cpi booked price == FILL price_e6
3. **Money path.** `resolveCpiLeg` (policy `request`, no context read offline), compared with FILL `executed_q` / `price_e6`. Fee is `computeFeeUsd` at the resolved size and price, compared with `fee_atoms`/1e6.
4. **Liquidations.** REDUCE reason 3 vs both legacy marker functions, and vs `decodeV22LogEvents` + `liquidationMarkers` (open gate).

**Controls:**
- Rerun of A+B: identical summary and rows.
- NEG=1 corrupts one field of every 7th live fill, rotating size/side/asset/fee/trader. Result: differ 19, refVsLive size 3, side 4, asset 4, fee 4, account 4. Live-vs-chain caught size 3, side 4, asset 4 and account 4. Ref-vs-chain stayed 0.

## Results

| field | ref vs live 5NGg (656 txs, 123 fills) | ref vs live 6kpg (740 txs, 726 fills incl. 8 tag 44) | ref vs chain = live vs chain (5NGg / 6kpg) |
|---|---|---|---|
| count | 0 | 0 | 0 / 0 |
| size (requested) | 0 | 0 | 0 / 0 |
| price | 0 | 0 | 0 / 0 (123/123, 718/718 booked == price_e6) |
| fee | 0 | 0 | see fee class: 123 / 714 legs off |
| side | 0 | 0 | 0 / 0 |
| asset_index | 0 | 0 | 0 / 0 |
| account | 0 | 0 | 0 / 0 |
| other (legPos, rebalance, liq markers) | 0 | 0 | liq: 0/25, 0/8 (shared) |

Money path on 5NGg: 123 legs. Resolved size == executed 123/123, price == 123/123. 6kpg: 714/718 sizes; the 4 off are the zero fills.

## Worked examples (signature, what each side says, the verdict)

### Fee: parser fee cap vs program fee (both parsers identical; chain is right; #388)

Each of these is TradeCpi on slab 7r63GLMd…, trader C21uQRUw…, asset 0, wire `feeBps`=100.

1. `4Jvu5hsn2wmECWYLHCeEynYfUuXuigFvxbyPZiZhvWDnwVAypCmh3Gqj3iLAQ5USVhUACXdzCA7dth3kry9rS4AX` (slot 531,188,140)
   - FILL: req = exec = +21,929,824, price_e6 23,940,000, fee_atoms 2,992,500, flags 0x08.
   - Parser: long 21,929,824, fee $5.250000 (1% of $525.00 notional). Chain: $2.992500 (57 bps).
2. `52Wci8ReWptdMcSH3ySfsVSbQU8ATjkmpQx4sQkZtSmaKEKCU3adayRrPaJXoeTz3fCR7XzhcX6YMF2ShVSunTBz` (531,189,107)
   - FILL: req = exec = −18,342,728 at 23.94, fee_atoms 2,415,187.
   - Parser: short 18,342,728, $4.391249. Chain: $2.415187.
3. `4B4JXZ1QXosmN4VAQ2D4dCuX54s3TgkqTQmi8RRiRQVTZE7ZjAvtFuhPTrqse5bgCsyoGdX43gvEeFt4JrKmPVkr` (531,189,372)
   - Same shape as example 1. Parser $5.25 vs chain $2.9925.

**Verdict:** the program's FILL `fee_atoms` is the fee actually charged. The wire `feeBps` is documented in `ParsedFill.feeBps` as "the taker's fee CAP off the wire (not the fee charged)". Every other field of these legs matches. #388 already moves the fee to the fill_event, so no new PR.

### Size: zero fills stored at requested size (both identical; chain is right; #388)

No examples on 5NGg (0 zero fills in this window). On 6kpg, all have cpi kind `call`, FILL flags 0x0c (ZERO|MATCHER) and fee_atoms 0:

1. `2jNvvugjjWSEv7RAcbob4HLik4CUN61krteiD1MVXS4FgkEBhAXZLjRFr1w3yMrUdD8Jnjqu9QrnKvnin1LJ8AAr` (513,055,733), slab 7f52gFQc…: parser long 7,500,000; FILL executed 0.
2. `4HMi5a7nM4T5oiQxiM9hShu4Gv9BjmoR7Hnbgi85Szpug79LrAqFZaGNEx2hS78dEkRGyFBQYca6tzp4gAQZVqHd` (518,850,090), slab 6YppKdUi…: parser long 5,738,332; FILL executed 0.
3. `8h8wYtnvp4A37VCWpr7ifRReGFEybEKnwaCXT5FwawLhqrCmBafjmcZ5vCXM6npt94KnhZLtSax2PX2CymX2Pyx` (518,850,358), slab 6YppKdUi…: parser long 2,295,332; FILL executed 0.

**Verdict:** the chain is right: nothing executed. The parser size is the request by design. `resolveCpiLeg` with a live matcher-context read returns `zero-fill` when the context still holds the req_id, and only the no-read fallback stores the upper bound. #388 fixes this from the FILL event.

### Liquidation: legacy `parsePercolatorLiquidations` finds 0 (both identical; chain is right; no stored-data impact)

Each of these is a 5NGg tag-5 crank with one REDUCE reason 3. ref 0, live 0; log path 1 marker, exact:

1. `26ompKUnS6bgGmz6kVsTTV4ZQFT9McYAr5toZgmr9gPifCG2pUYkUSZNG4kVmRYdABiRq7n3AjkbEHwCRDKnqT4e` (531,188,176)
2. `3A5jPFXjz4ZAQUQSMaRZraF8WFSQ62BZ2Jkkh2sA97upDfL5cHCLupf3Ci6zj38XaixESkMdfgwZGTfQ2Hquvw2u` (531,189,403)
3. `bttwRp6A99LE6RG5mPm9jYH3WZ5EatENtHdsfgGb2x3wgqCsx1on7uHwM5JpavXQRPRX9LgVuvaXtzMQLmeXiRS` (531,189,669)

**Verdict:** the program's REDUCE r3 names the liquidated portfolio. The legacy function looks for a v17 crank shape that v2.2 never emits, so the chain is right there. The indexer stores liquidations from `liquidationMarkers`, which matched all 33 (25 + 8) on slab, portfolio and asset. No row is lost.

### Failed txs (no mismatch, listed for coverage)

Both parsers return 0 fills, and neither tx has any wrapper event:
- `5gjQeSP5QtnXrWGHsLTojTVCEdMSkaW8mBuzH2hxRcqtMDMSBvfUQ2HsvAETf3ooDQV2ButtnYAmD8trZSW5Eobp` (failed TradeCpi)
- `35g4NKSZmkCiPD4M2zhPS4bTzxRbZase76yn5UupXZGtdFjJiy8N5pdE8mpjTUsK2jKw97As21VX6jY3wvqQKAri` (failed TradeCpi)
- `ikLhfnuHAXVsRuAJtcnAN9QyeGmmQTSViQaXDriKm9FYconcn3mqURVaWHCHapn7P9fMwBvyTs4VX2jnEJzMUmr` (failed crank, Custom 22)

## Doubts

- Money path offline uses no matcher-context read, so all legs resolve as `upperBound`. The size still equals the executed size on 123/123 (5NGg).
- Set B was normalised from raw `json` encoding. For unknown-program instructions this gives the same programId/accounts/data as jsonParsed. Set A (415 jsonParsed) alone already meets the ≥300 bar.
- Not covered by real data: multi-asset, batch, NoCpi, EvictAndTrade. None exist on devnet.

## Files

All in `~/agent-worker/reports/IDX-DIFF-REPORT-TXPARSERREFDEVNET/`:
- `fetch2.mjs`, `census.mjs`, `diffref2.test.ts`, `vitest.config.mts`, `run.sh`
- `data/` (sig lists, `tx/`, `rpc-calls.json`)
- `run-5ngg-{1,2}.json`, `neg-5ngg.json`, `run-6kpg-2.json`
