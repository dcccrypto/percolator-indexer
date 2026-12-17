# Percolator-Lean decoder (`src/lean`)

The Lean Core emits **no events** (percolator-lean `ARCHITECTURE.md` §2). Everything below is derived from instruction data, the
transaction's token-balance changes and the pre/post bytes of the accounts the transaction names. Pinned to the DEPLOYED pair
percolator-lean `d8dee78` + lean-svm `4adb202` (layouts: `layout.ts`, from percolator-cli `e522b980`, cross-checked with `Layout.lean`).

Entry point: `decodeLeanTransaction(tx, programs, states)` in `decode.ts` (pure, no DB, no RPC). Writers: `services/leanRecorder.ts`.
Input adapters: `tx.ts` (`leanTxFromParsed` for a jsonParsed transaction, `stateReaderFromBase64`).

## Op -> table (`decode.ts` line numbers at this commit)

| Lean op | handler | writes | amounts come from |
|---|---|---|---|
| core 23 TradeWithMatcher | `decodeTradeWithMatcher` :152 | `trades` (one row per fill leg, `size_provenance = matcher_exact`) + `lean_events.fill` | matcher ctx POST quote slot `(execPrice, fillQty)`, accepted only if ctx `seq` == the CPI request's `seq`; fee = market `rewardAccrued` POST-PRE (one fee-affecting ix per market) |
| core 11 Trade (bilateral, modes 0/1) | `decodeBilateralTrade` :247 | `trades` (one row, long owner) + `lean_events.fill` | ix data `qty`, `execPrice` (0 = market mark); fee as above. Modes 2/3/4: reported, not decoded |
| core 12 Liquidate | `decodeLiquidate` :307 | `trades` (`is_liquidation = true`, victim owner as `trader`, `leg_index = 1000 + 100*ix`) + `lean_events.liquidation` | size = victim leg rawBasis PRE-POST, price = market mark, fee = liquidator token balance change |
| core 2 CreateMarket | `decodeCreateMarket` :369 | `markets` (via `insertMarketRow`) + `lean_events.market_created` | ix data; `deployer` = tx fee payer (ASSUMED); `marketId` = market POST state |
| core 6 / 7 DepositCollateral / WithdrawCollateral | `decodeCollateralMove` :437 | `lean_events.collateral_deposit` / `collateral_withdraw` | ix data, cross-checked with the dex vault token delta |
| core 8 / 9 / 24 / 25 Deposit/Withdraw Insurance / Buffer | `decodeMarketPoolMove` :464 | `lean_events.insurance_*` / `buffer_*` | ix data, same cross-check |
| core 21 ClaimReward | `decodeClaimReward` :480 | `lean_events.reward_claim` | destination token delta (ix `amount` 0 = all) |
| core 17 / 13 / 19 | `decodeClaimResolved` :491, `decodeClearDeadLeg` :506, `decodeCloseAccount` :523 | `lean_events.resolved_claim` / `dead_leg_cleared` / `account_close` | state diff / account magic |
| core 0, 5, 14, 16, 22 | dispatch :621-670 | `lean_events.dex_init` / `portfolio_open` / `market_winddown` / `market_resolved` / `matcher_bound` | accounts |
| core 4 UpdateOracle, 10 RefreshLeg | dispatch :670 | nothing (counted in `ignored`) | high volume, no user-visible fact |
| vault 2 / 3 / 5 / 6 | `decodeVault` :542 | `lp_vault_events` `deposit` / `execute_redeem` / `request_redeem` / `cancel_redeem` (feeds `kpi_lp_depositors_weekly`) | deposit: ix amount + receipt shares POST-PRE; withdraw: dest token delta + burn |
| vault 0 | `decodeVault` | `lean_events.vault_init` | accounts |
| vault 1, 4, 7, 8 | `decodeVault` | nothing (`ignored`) | |
| insurance module tags 51-54, reward 41-44; RiskController (152,161,165-168) and LongTailVault (161-168) tables scoped per emitting program | `decodeCompanions` :595 (`events.ts`) | `lean_events.ins_module_event` / `reward_module_event` | the modules' own `sol_log_64_` lines |

Anything a fill/liquidation needs and cannot prove (ctx rewritten, state missing, ...) becomes `LeanDecoded.unresolved` and an
`unresolved_fill` marker event (the v2.2 `events_unknown` idea): unknown is never recorded as "no fill".

## Units
`trades.size` = base units (POS_SCALE 1e6), `trades.price` = USD per token (E6 / 1e6, `price_lot_exp` 0), `trades.fee` = USD,
`trades.side` = the row trader's direction (long = buys), `trades.asset_index` = 0 (a Lean market is its own account),
`trades.leg_index` = the fill's ordinal in the transaction, `trades.created_at` = block time.

## Regenerating the fixture
`tests/fixtures/lean/m1-local/`: `capture-fixtures.mjs` (run against a LIVE surfpool 1.10 right after an e2e, it uses the
`surfnet_getTransactionProfile` cheatcode for exact pre/post account data), `build-fixture.mjs` (trims it). Source run: percolator-lean
`d8dee78`, lean-svm `4adb202`, ~/leanmig/e2e/e2e-local.sh (GREEN, 58/58).
