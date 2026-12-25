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
| core 11 Trade (bilateral, modes 0-4) | `decodeBilateralTrade` | `trades` (one row, pflL's owner; via a RiskController v8 Op 1 the real taker) + `lean_events.fill` | ix data `qty`, `execPrice` (0 = market mark); fee as above, RC fills may fall back to a flagged tradeFeeBps estimate |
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
| vault 9 SettleMaturedWithdraw | `decodeVault` | `lp_vault_events` `execute_redeem` | own payout transfer; burn = receipt PRE `pendingWithdrawShares`, unknown (null) without account state |
| vault 1, 4, 7, 8 | `decodeVault` | nothing (`ignored`) | |
| unknown core / vault / insurance opcode | `unknownInstruction` | `lean_events.unknown_instruction` | accounts and data length |
| insurance module tags 51-57, vault 65-66, reward 41-44 (any other tag: `UNKNOWN`); RiskController (152,161,165-168) and LongTailVault (161-168) tables scoped per emitting program | `decodeCompanions` :595 (`events.ts`) | `lean_events.ins_module_event` / `reward_module_event` | the modules' own `sol_log_64_` lines |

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


## Companion programs of the journey slice (RiskController v8, Launcher v10, FeedRelay v3)
Decoded from instruction data + logs + token balances; they work with NO pre/post account state (`ingest.ts`). The CPI parent of every
inner instruction is reconstructed from `stackHeight` (`Loc.parent`), and each companion log line is attributed to its own frame
(`invokeSeq` in `events.ts`: the n-th `invoke [d]` line is the n-th instruction in pre-order).

| program op | writes | notes |
|---|---|---|
| RC Op 1 Trade -> Core Op 11 mode 4 | `trades` (trader = RC account 9 takerOwner, side = takerBuys) + `fill` event | EVT_FILL (152) has two layouts: the gate line `[wAfter, nCap, rcLong, rcShort]` first, the fill `[qty, px, utilFeeBps, takerBuys]` last; the fill must equal the Core call or the row is refused |
| RC Op 14 Drain / Op 13 Split | `rc_drain` / `rc_split` (+ `rc_topup` for the Split's Core deposit) | never a `trades` row; their Core calls go to `ignored` |
| Launcher Op 1 -> Core CreateMarket | `markets` (deployer = Op 1 account 2, status `unverified`) + `market_created` | a Core CreateMarket NOT through the Launcher is not listed once `programs.launcher` is configured |
| Launcher Op 3 / 7 / 9 | `market_activated` / `market_unverified` + `LeanDecoded.marketStatus` (recorder -> `markets.status`) | needs EVT_ACTIVATE 93 / EVT_UNVERIFY 98 in the frame when logs exist |
| Launcher logs 91-99 | `launcher_event` | fee splits are EVT_DISTRIBUTE 92 / EVT_LP_SHARE 95 |
| FeedRelay Op 2 / 5 / 6, EVT_HOLD target 0 | `relay_halt` / `relay_register` / `relay_retire` / `relay_hold_not_active` | EVT_CRANK 123 and live holds are `ignored` |
| FeedRelay Op 3 crank -> Core Op 4 UpdateOracle | `relay_crank` (price, fund sign, fund units) | exact from the Core ix; the collateral each position paid in funding is NOT derivable without account state |

Money moves (Core 6/7/8/9/21/24/25) are cross-checked against the call's OWN SPL transfer CPI, not a transaction-wide vault delta.
`ingest.ts` lists what each Core op needs when there is no state.

## The rewritten Core (`coreRules: "rewrite-v1"`)
Older stacks are served as before. A rewrite stack gets its own instance: own database file, own port, own manifest. A database holds one
Core, one Dex and one cluster; the service refuses to start on another's.

### Start a second instance
1. Manifest (public JSON): `schema: "percolator-lean-stack/1"`, `network: "devnet"`, `genesisHash`, `coreRules: "rewrite-v1"`, `dex`,
   `programs.{percolator, insurance_module, reward_module, launcher, feed_relay, risk_controller, propamm}.id` (each named; `"NOT_DEPLOYED"`
   when left out), `programs.oracle_adapter.id` (for index prices), and optionally `markets.<SYM>.{market, adapterCfg | relayCfg}` for markets
   not made by the Launcher, `maker.ctx` (the matcher account).
2. `tsx src/lean/service.ts --stack <manifest> --db <new file>.sqlite --port <free port, not the old one>` (container: `deploy/lean`, with
   `LEAN_STACK_MANIFEST`, `LEAN_DB`, `INDEXER_PORT`, a fresh `/data` volume).
3. Environment: `LEAN_CLUSTER=devnet`, `LEAN_RPC_URL` (or `LEAN_RPC_URL_FILE` in the container), `LEAN_WS_URL` when the websocket is not at the
   RPC url (`off` = none), `LEAN_RPC_FALLBACKS`, `LEAN_INDEXER_CORS_ORIGINS`, `LEAN_INDEXER_HOST`.
4. Start slot: there is no setting. The first pass reads the whole history of the Dex, Launcher, RiskController and insurance program; start
   the instance when the stack is deployed. Price history starts when the instance does.
5. Check `/health`: `status: "ok"`, `coreRules: "rewrite-v1"`, `websocket: "up"`.

### Market data
`GET /lean/market-stats`, `GET /lean/candles?market=&secs=&before=`, `GET /lean/markets?since=` (unix ms; compare with `indexedAt`).
Prices and notionals are E6 strings, times unix ms. Funding (`funding8hE6`, `fundingPaidLast8hE6`) is millionths of notional per 8 h
(100 = 0.01%), positive = longs pay; the first is what was charged over the last 5 minutes, scaled to 8 h. `null` = unknown:
- volume / trades: the history is not read up to now, or a fill in the window could not be read (`/lean/events?kind=unresolved_fill`);
- funding paid: sampling does not reach back 8 h (or to the market's birth), or a gap straddles that edge;
- index: no oracle cfg found for the market, or the feed was never read.

### Catching up
A websocket silent for 10 s is replaced. While it is down the Launcher is polled every 2 s, everything every `--poll-ms` (30 s), the accounts
every 10 s. With it up, a full pass runs every 60 s and the accounts are read every 30 s, so a push that never came is made up within that.
Every (re)connect runs both at once. Trades are never lost this way (they are read from signatures); prices between two samples are.
A Liquidate / Takeover logs nothing: its size needs the portfolio as it was before, which only a running instance has. One found while
catching up may stay unresolved.

### The read path (data-path-1224)
What the API sends, how fresh it is, and what to set.

**Answers carry their age.** Every JSON answer has `x-data-age-ms` (time since it was built) and `x-indexer-pass-age-ms` (time since the indexer last finished a pass; -1 = never).
`/lean/market-stats` rows have `markAgeMs` (age of the newest price sample of that market, null = never sampled): a page that shows a mark as current looks at it.
Lists are `cache-control: public, max-age=1` (an edge cache then costs the origin one request a second per URL), stats `max-age=1`, `/health` `no-store`.
The answers are built once and shared: valid while the store has not changed (`LocalLeanStore.version`) and for 250 ms after it did, never older than 5 s;
`/lean/market-stats` is served stale while it is rebuilt (its 24 h and 8 h figures are reused 5 s, its marks, open interest and status come from memory on every build).
Nothing here is a source for a signature: positions, margin and order limits are read from the chain.

**One stream instead of polling.** `GET /lean/stream[?trader=][&market=]` is Server-Sent Events:
`hello` (first, with the current id), `trade` (a new trade row: the row of `/lean/trades`), `market` (a market newly listed), `marks` (`{"asOf","m":[[market,markE6,markAgeMs],...]}`, changed marks, at most once a second, no id),
`reset` (the client is more than 1,000 rows behind or its id is from another database: read the lists again). `trade` and `market` carry an id `<trade>.<market>` (the row numbers reached);
a browser's `EventSource` resends it as `Last-Event-ID` after a drop and gets exactly the rows it missed, once, in order, also after an indexer restart. 5,000 connections at most (503 then).
`beat` (`{"asOf","slot","passAgeMs","ws"}`, every 5 s to everybody and once on connect, no id): this server is alive, its websocket is `up|down|off`, its last chain pass is `passAgeMs` old. An SSE comment is invisible to a browser's `EventSource`, so without `beat` a page cannot tell a quiet market from a dead feed. `?trader=A,B` and `?market=X,Y` take up to 8 comma-separated values (a wallet and its seat accounts).

**Market accounts by one subscription.** The websocket holds 4 subscriptions (slot, logs of the Dex, logs of the Launcher, ONE `programSubscribe` on Core filtered to this Dex and the market size)
whatever the number of markets; before, it held one `accountSubscribe` per market, oracle config and price source (3 per market: the public endpoint's 250 cap was reached at about 80 markets).
Markets of other stacks under the same Core are filtered by the server (memcmp on the dex) and again by the indexer. `LEAN_WS_STREAM=accounts` brings the old way back.

**Settings** (environment; defaults are for the free endpoint):

| variable | default | with a keyed endpoint | what it does |
|---|---|---|---|
| `LEAN_FAST` | off | `1` | a pushed signature is read at the next 250 ms tick (gate 250 ms, retry 500 ms) instead of after the 1 s / 2 s gate; about 3 requests per transaction |
| `LEAN_PUSH_GATE_MS`, `LEAN_PUSH_GATE_LAUNCHER_MS`, `LEAN_PUSH_RETRY_MS` | 2000, 1000, 2000 | | the single values behind `LEAN_FAST` |
| `LEAN_SAFETY_PASS_MS` | 60000 | 120000 | full listing pass while the websocket is up (it only catches a push that never came) |
| `LEAN_SAMPLE_MS` | 30000 | 60000 | read of markets, oracle configs and price sources while the websocket is up |
| `LEAN_FETCH_AHEAD` | 8 | 32 | `getTransaction` calls in flight while catching up |
| `LEAN_WS_URL` | the RPC url | the keyed `wss://` url | one websocket, subscriptions only |
| `LEAN_WS_STREAM` | program | | `accounts` = one subscription per account |

**Database.** SQLite (WAL, `synchronous=NORMAL`), one writer, one database transaction per decoded transaction, market samples written behind (quarter second) in one transaction,
statements prepared once, an index for every read (newest first, so a request reads `limit` index entries). Indexes are created at start, in place, on an existing file.

### Entry price and per-fill profit (rewrite-v1 only)
A number is given only when it is exactly what Core's rules give, and when the indexer can show that it has everything the number depends on. Otherwise it is `null` with a reason. Display only: signing and order limits read the chain.

**One gate.** `proof.ts` decides for every history (one portfolio in one market) what may be shown; `positions.ts` only calculates. Missing evidence counts as missing data, also when nothing went wrong visibly. The evidence, from the first slot on:
| evidence | shown by | without it |
| --- | --- | --- |
| everything that names the Dex is listed and read up to `throughSlot` | the Dex's own listing, asked with `minContextSlot`, joined to the one before; kept over a restart | a transaction that is known and not read ends every figure at its slot; a listing that does not join leaves a marker for good |
| the history has its beginning | the recorded creation of the market (Op 2) and opening of the portfolio (Op 5); for `complete` also of the Dex (Op 0) | `null`; `complete: false` |
| every instruction that may move a position left a row | the decoder checks each Core call against the markets it names; an unknown instruction counts as one that may | an `unresolved_fill` per market, which ends the figures there |
| the rows are the wallet's own, recorded by these rules | the event written with each row, `seen.rules` | `null`, and the transaction is read again |
| units are contracts | no liquidation that cuts a side before | sizes and entries `null` |
| the market was active | a read of the market that showed it active | `null` from the first slot after that read |

`GET /lean/positions?trader=<wallet>`: one row per open position, per **portfolio** and market (an owner may have several portfolios, so two rows can name the same market).
- `entryPriceE6`: volume-weighted average of the fills since the position was last flat, rounded down; `entryRounded` says whether it was, `entryExact` `{num, den}` is the exact fraction.
- `proof`: `"fold-only"` = the entry is exact for the recorded fills; `"unknown"` = no entry price, see `reason`. The indexer never reads the chain while it answers.
- `exactAt`: the slot the row is exact at. A trade after it is not in the row. `null` = the row gives no figure.
- `throughSlot`, `complete`: `true` = every position the wallet held at `throughSlot` is listed, except one that is known to have ended since. A listed row may still have `null` figures. `false` + `reason` otherwise.
- `source`, `readSlot`, `readAgeMs`: where `size` and `side` come from. `"stored-read"` = the portfolio as the indexer read it at slot `readSlot`, `readAgeMs` before the answer was built (add the header `x-data-age-ms`; `null` = not recorded);
  with an entry price it also means that this read and the fills agree. `"fills"` = no read since the last fill. `null` = nothing is known. `size` is `null` where units may not be contracts (ADL) or a position can end unseen (wind-down).

**The contract with the app.** An answer describes the past: `exactAt`, `throughSlot`. The app reads the portfolio from the chain anyway. It shows `entryPriceE6` only when `entryPriceE6 !== null` and the portfolio address, market, `side` and `size`
equal what that chain read holds (units, and only while the market's `rawLong = oiLong` and `rawShort = oiShort`); otherwise it shows its own size and no entry. A match proves the size, not that nothing happened in between:
a position closed and opened again at the same size since the last pass looks the same until the next one, so the app also hides the entry when `x-indexer-pass-age-ms` is old, and after a trade of its own until a fill of that trade is listed.

`GET /lean/fills?trader=<wallet>[&market=<address>][&limit=]`: the fills, newest first.
- `realizedPnlAtoms`: **gross, from the fills alone**: (price - exact average entry) x closed size, without fees, funding and the rounding of Core's settlements, rounded down once (a loss up, as Core does); `realizedRounded` says whether it was.
  Core has no such number (it settles the whole position at every price move): the sum of these is not what the portfolio gained.
- `side` of a liquidation is the side of the position that was closed. `priceE6` of a liquidation or takeover is always `null` (`priceReason`): it is at the mark of its moment, which the transaction does not carry.
  `/lean/trades` shows the last sampled mark there: an approximation for a chart, not the price.
- `priceE6: null` always comes with a `priceReason`. `size: null` with a `priceReason`: recorded by an older version (see "An existing database" below), or a liquidation or takeover on a side that was cut before (the transaction shows units, not contracts).
- `feeAtoms`: the market's measured fee credit for the fill (both traders); `null` on a live RPC, which gives no state from before a transaction. `feeTakerAtoms`: Core's rule, its rate at the mark on the contracts the taker opened, 0 for a pure close; a measured fee has to fit it.
  Known for matcher fills (the mark is in the request) and for Op 11 at the mark. `null`: Op 11 at another price that opens contracts (the mark is not in the transaction), a RiskController fill (it carries the controller's own fee too), a fill whose closed part is not known.
- `readSlot`: the stored portfolio read that agreed with the fills; `null` = the figures were not checked against any.
- `throughSlot`, `complete`: `true` = no fill, liquidation or close of this wallet up to `throughSlot` is missing (older ones than `limit` are cut off without a word). `false` + `reason`: fills as the Op 11 seller or as a maker (never listed), a takeover by the wallet, a RiskController split or drain,
  a transaction that is known and not read, a listing without its beginning, a cleared position, a market that winds down with a position in it, a reused market address, rows of an older version.
- `fundingAtoms`: always `null` (settled inside the portfolio, not in the history).

What ends the proof of a portfolio's market, from that slot on (figures of earlier slots stay): any liquidation in the market that is not a takeover (it may cut the other side, ADL), a transaction that could not be read,
a fill where the portfolio was the Op 11 seller or the maker, a takeover by it, a RiskController split or drain. Fills of different transactions in one slot whose order would change the result: until the position is flat again.
A market that is not active: Core's Op 13 closes anybody's position there and names no dex, so the default sources never list it. Figures up to the last slot in which the market was READ as active stay; later ones are `null`, and so are sizes. A resolved market holds no position.
What was traded in a market that had already ended when this database was made has no figures.
A Liquidate (Op 12) closes positions in several markets at once: a market whose outcome is not known gets an `unresolved_fill` of its own. The size of a liquidation or takeover is written only when the portfolio's own listing shows that nothing else moved it between the two states.
A market address that held two markets (Core lets the holder of the key create a new one after CloseMarket): no figure, no size and no fee there, for either. It shows by a second `market_created`, or by an account read with another market number or dex.
A matcher fill is recorded only with the bytes its own transaction left in the matcher's account (nothing else named the account from the trade's slot to the slot of the read), or recomputed when the maker's settings are shown unchanged since.
Neither the answer number nor quotes that fit the settings are proof: a settings change keeps both, and anybody can ask the matcher for a quote with any number. Otherwise it is an `unresolved_fill`.
Reads that belong together may be answered by different nodes. A read from a node behind the transaction is not used, a listing that has to show "nothing else happened" is asked with `minContextSlot` of the read it is compared with,
and a trade found through another source than the Dex waits until the Dex's listing shows it. The provider has to honour `minContextSlot`; one that refuses it is asked without, and the listing then proves nothing beyond its newest transaction.
An answer of `getTransaction` without `meta.innerInstructions`, or without the account it was listed for, counts as not read. One empty answer for a market closes nothing; a second one at a later slot does.
**An existing database.** At its first start under this version the liquidations and unread transactions are decoded again; one the RPC does not list any more leaves a marker, which takes away the figures of every market that existed then, from that slot on.
Matcher fills and liquidations recorded by the older version stay in `/lean/trades` but give no figure, price or size here: its proofs were weaker and nothing in the rows tells. For more, start with a new database.
What leaves nothing proven: a listing that was cut before the market or the portfolio was created (a new database on an RPC that keeps less than the whole history), a transaction that was given up on (for good, `/health` `skippedSignatures`), an indexer still catching up, more than 2,000 fills of the wallet (use `market=`). `complete` is then `false`.
