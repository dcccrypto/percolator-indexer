# Percolator-Lean decoder (`src/lean`)

The Lean Core emits **no events** (percolator-lean `ARCHITECTURE.md` §2). Everything below is derived from instruction data, the
transaction's token-balance changes and the pre/post bytes of the accounts the transaction names. Pinned to the DEPLOYED pair
percolator-lean `d8dee78` + lean-svm `4adb202` (layouts: `layout.ts`, from percolator-cli `e522b980`, cross-checked with `Layout.lean`).

Entry point: `decodeLeanTransaction(tx, programs, states, ctx?, walletOfSeat?)` in `decode.ts` (pure, no DB, no RPC). Writers: `services/leanRecorder.ts`.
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
| RC Op 14 Drain / Op 13 Split (older controller only; see "Trades through a seat") | `rc_drain` / `rc_split` (+ `rc_topup` for the Split's Core deposit) | never a `trades` row; their Core calls go to `ignored` |
| Launcher Op 1 -> Core CreateMarket | `markets` (deployer = Op 1 account 2, status `unverified`) + `market_created` | a Core CreateMarket NOT through the Launcher is not listed once `programs.launcher` is configured |
| Launcher Op 3 / 7 / 9 | `market_activated` / `market_unverified` + `LeanDecoded.marketStatus` (recorder -> `markets.status`) | needs EVT_ACTIVATE 93 / EVT_UNVERIFY 98 in the frame when logs exist |
| Launcher logs 91-99 | `launcher_event` | fee splits are EVT_DISTRIBUTE 92 / EVT_LP_SHARE 95 |
| FeedRelay Op 2 / 5 / 6, EVT_HOLD target 0 | `relay_halt` / `relay_register` / `relay_retire` / `relay_hold_not_active` | EVT_CRANK 123 and live holds are `ignored` |
| FeedRelay Op 3 crank -> Core Op 4 UpdateOracle | `relay_crank` (price, fund sign, fund units) | exact from the Core ix; the collateral each position paid in funding is NOT derivable without account state |

Money moves (Core 6/7/8/9/21/24/25) are cross-checked against the call's OWN SPL transfer CPI, not a transaction-wide vault delta.
`ingest.ts` lists what each Core op needs when there is no state.

## The rewritten Core (`coreRules: "rewrite-v1"`)
Older stacks are served as before. A rewrite stack gets its own instance: own database file, own port, own manifest. A database holds one
Core, one Dex and one cluster; the service refuses to start on another's. It is written by one version of the decoder only (`DECODER` in `local-store.ts`, `meta.decoder` in the file).
The service opens the `--db` file only if it carries this version's mark, and makes a new one only where nothing lies at all: no file, not even an empty one, no `-wal`, `-journal` or `-shm`, no link. Everything else is refused at the start with one sentence and exit code 1, and stays as it is. While another process is using the file, a start can end too, after some seconds: with "another process is using it, try again" or "database is locked". Then keep the path and start again.
Does another program open the file first (Litestream on AWS), then make the file before that: `tsx src/lean/init.ts --db <file>`. It needs no network and no manifest, writes nothing when the mark is there, and ends with 1 where this rule refuses. (Whether the file is of this cluster, Core and Dex the service checks at its start.) A restored copy carries the mark already.
Copy a file with `VACUUM INTO`, or stop the service and take the file with its `-wal`; a plain copy of a file in use can be damaged. A version that writes rows otherwise needs a new file:

1. Start it beside the running one, with a new `--db` and another port. It reads the whole history from the chain (devnet, 46,694 transactions: 21 minutes).
2. When its `/ready` answers 200, send the readers there and stop the old one. Do not move, copy over or delete the old file. Going back is the old version with the old file, never with the new one: versions from before the mark do not look for it and would write into it.
3. What was sampled while the old one ran is not in the new file, because the chain does not keep it: candles, the prices and funding in them, and the 24 h high, low and change that come from them. They begin when the new one starts, and the funding paid over 8 h is `null` until it has run for 8 h, so start it early. A file that goes on after a time away lacks the prices of that time in the same way, and nothing says so.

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

### Trades through a seat (RiskController op 14 FastFill, `seats.ts`)
A FastFill names the trader's seat (PDA `["seat", rcCfg, wallet]`), not the wallet. What decides what:

| field | from | checked against |
|---|---|---|
| side, size, price | the data and accounts of the Core Trade that the FastFill calls (Core trades exactly that or fails) | the signed order (seat, side, reduce-only, size, worst price) and the FastFill's own log line `EVT_ORDER` 170 (order number, price, size); any disagreement = no row |
| trader | the seat's wallet: who signed the order, else an instruction that names seat and wallet (OpenSeat, SetKey, SeatWithdraw, CloseSeat, ..), here or in an earlier transaction (table `seats`), else the seat account, read once per seat and pass | the seat's address must derive from it, whatever the source |
| fee | as for every fill (`trades.fee`) | the pool's spread and crowd fee are inside the price and not shown apart |

`GET /lean/trades?trader=<wallet>` has these fills; `trader` is never a seat. The fill event's `detail` has `via: "FastFill"`, `seat`, `order_number`, `order_key`, `requested_qty`, `limit_px_e6`, `covered_exit`.
When nothing names the wallet (a trading key signed, the seat was opened before this database's history and is closed now) there is no trade row but an `unresolved_fill` event with the reason, so volumes say unknown (`null`) and not less.
A seat read that fails, or that an endpoint behind the fill answers, is retried like a failed `getTransaction`.
Closes by the pool: one row for each Core Trade under 16 SettleClose, 22 CloseUnder (`is_liquidation`, as is its Core Op 12) and 23 CloseTwo (not a liquidation), size and price the Core call's, trader the seat's wallet (not known: no row, an `unresolved_fill`). For its Core Op 12 see "Catching up". `side` is the direction of the trade; under 22, as for every liquidation, the side of the closed position. CloseTwo is two seats against each other and has one row, the buyer's (the short seat): the long seat's close has no row. Op 21 CloseWinner only marks a seat.
A close that is told because no transaction read so far names the wallet of its seat is read again once after one does, by a catch-up that reads back to it; if the node's list leaves it out just then, it stays told until the next catch-up that reads that far back.
**A dead-leg clear in a wind-down** names no wallet, side or size. Its row is worked out from what is on record when the clear is read, so it is the one row that can be missing, or wrong, with nothing that tells it. There is a row only if
- the history is read from its start and no transaction was given up on; the start of the wind-down is on record, in an earlier slot or before it in the same transaction, or is found among the market's 100 transactions before the clear (only while the market's account exists);
- one single owner has ever opened the portfolio's address up to then, and the net of its recorded fills is not zero and is the units that Core (and the controller) logs, if the log has that line;
- nothing moved the position without a row of its own: up to the clear's slot no close by Core Op 12 and no takeover in that market, whoever sent it (such a call that was told without a market counts for every market), nothing told as unknown that names this portfolio or none, no fill of it in the slot of the clear or of its clear before that, and it was never the pool's or another maker's, the long seat of a CloseTwo or the seller of a Core Trade that somebody sent directly.

When something that the row needs comes late (an opening, a fill, a close, the start of the wind-down), the clears of that portfolio and that market from its slot on are read again, by a catch-up that reads back to them, and the row comes, goes or changes in place. Not reached: a close by Core Op 12 or something told as unknown that is listed late in the clear's own slot (only later slots count for what a second reading writes anew), and a clear that the node's list leaves out of that very catch-up; both keep the row they had, and nothing says so. Until then it is missing, or has a wrong side, size or owner. What a node never lists cannot mend anything.
A right row can go: when the clear's transaction is read again and one of the conditions above no longer holds: a close by Core Op 12 or a takeover in that market, or a fill of the portfolio, that came on record since and is not later than the clear's slot, something told as unknown that names the portfolio or none, or a transaction that was given up on. A new `--db` file has no row then either.
A clear whose transaction names none of the listed addresses (Dex, Launcher, RiskController, insurance program) is not read at all. Of the others without a row there is only the `dead_leg_cleared` event.
A clear's row has the seat's address as `trader` when the seat is closed and no transaction read so far names its wallet; it goes under the wallet as soon as one does.

### Market data
`GET /lean/market-stats`, `GET /lean/candles?market=&secs=&before=`, `GET /lean/markets?since=` (unix ms; compare with `indexedAt`).
Prices and notionals are E6 strings, times unix ms. Funding (`funding8hE6`, `fundingPaidLast8hE6`) is millionths of notional per 8 h
(100 = 0.01%), positive = longs pay; the first is what was charged over the last 5 minutes, scaled to 8 h. `null` = unknown:
- volume / trades: the history is not read up to now, or a fill in the window could not be read (`/lean/events?kind=unresolved_fill`), or a trade in it has no price or no size (`volume24hE6`, `trades24h`, and `v` of its candle). The row of a dead-leg clear in a wind-down never has a price: its market's figures are `null` for 24 h after it. A trade or an `unresolved_fill` of which no answer had a block time is left out, and nothing says so. A close by Core Op 12 / 15 is no trade (see Catching up);
- funding paid: sampling does not reach back 8 h (or to the market's birth), or a gap straddles that edge, or both sides were cut (or cleared) between two samples, for 8 h;
- index: no oracle cfg found for the market, or the feed was never read, or it has no price (a paused PushFeed feed). On a PushFeed feed it is the last price that was sent, before the relay's smoothing, in the unit of the mark.

**Slot time.** A slot is not 0.4 s everywhere (devnet about 0.24 s, mainnet about 0.216 s). The service reads `getRecentPerformanceSamples` once a minute
and uses that for the age of a price (`markAgeMs`, the candle it falls in) and for `funding8hE6`.
A failed read keeps the last measured value, also across a restart; 0.4 s is used only by a database that never had an answer.

### Catching up
A websocket silent for 10 s is replaced. While it is down the Launcher is polled every 2 s, everything every `--poll-ms` (30 s), the accounts
every 10 s. With it up, a full pass runs every 60 s and the accounts are read every 30 s, so a push that never came is made up within that. A pass reads the newest 100 signatures of each source, and more until it is behind the slot up to which it has read that source before (`listed:<source>` in the table `meta`; a push reads the Dex alone, so a known signature says nothing about the other sources). A file without these marks is listed whole once at the start (`behind` until then). The first pass after a start and then one every 10 minutes reads pages of 1000 (so up to 40,000 new signatures without a catch-up) and goes 5,000 slots further back (about 20 minutes), for what a node listed late; what comes later than that is not read, and nothing says so.
A catch-up reads back to the marks, too, not to the first signature; where known transactions are to be read again it goes back to the oldest of them (`unread` in `meta`). It is limited to `LEAN_BACKFILL_PAGES` pages of 1000 for each source (3000).
A listing that ends above what the source has shown before came from a node that is behind: the pass marks nothing read and is tried again; what the listings show as newer than all that is recorded is read ahead meanwhile (the newest 100 of each source). So does a catch-up whose listings together lack a signature that the file knows. A doubted listing is looked at again at every whole pass until it has what it lacked, however far newer signatures have pushed that (`hole:<signature>` in `meta`). A known transaction that a listing lacks is deleted (a confirmed block that was dropped) only when the finalized chain shows it (`getBlocks` / `getBlock`: the block of its slot is without it, or the chain passed over the slot). A `null` from `getTransaction` shows nothing, and a node that does not serve those two calls never has anything deleted. More than 64 known ones lacking, some newer than the oldest listed, count the same; where all that is lacking is older than everything listed (a node that keeps less history) and none of it was doubted before, a pass outside a catch-up is good. A lacking signature with something listed at or after it is marked at the third whole pass that finds it so, and no sooner than a minute after the first: it stays as recorded, the pass goes on, `/health` stays `ok`, counts it in `unlistedSignatures` (and the mark, `skipped:listing:lacking`, in `skippedSignatures`), and the 24 h figures are given although a trade that the same listing hid may be missing from them. The chain is asked again about the newest 64 marked ones with each second look, and one that it shows dropped is removed. While that mark stands, a dead-leg clear gets no row; when it goes, which is when the listings show every marked signature again (a start lists back to a little before the oldest), the clears without a row are read again. A listing that only ends early (nothing listed at or after what it lacks: a node that is behind, or one that lacks the newest signature of a quiet chain, which look alike) is not marked this way, nor are more than 64 in a catch-up: after 20 passes and 10 minutes it is taken as it is, with `ALARM` in the log. The mark `skipped:listing:<source>` is set when one source's own listing ended too early, and `skipped:listing:all sources` at the end of a catch-up; with one of these two `/health` says `degraded` and the 24 h figures are unknown for a day, and the mark itself stays until a start whose catch-up finds the listings whole.
Every (re)connect runs both at once. A silent websocket loses no trades (they are read from signatures); prices between two samples it does.
A transaction that cannot be fetched in 20 passes and 10 minutes is given up on, with `ALARM` in the log; the 24 h figures then say unknown for a day.
`/health` says `ok` only if the last clean pass over every listing is younger than the limit (5 minutes, longer with a slower safety pass), no catch-up runs, and no transaction to fetch and no doubted listing has been waited for through more than two whole passes: the figures of the last good pass stand that long. Otherwise it says `catching-up` (`degraded` with a gap mark of the last 24 h, `stale` with a 503), and `volume24hE6`, `trades24h` and the candles' `v` are `null`. A new process says `catching-up` until its first clean pass.
Until then a pass records nothing newer than it, `/ready` says so at once ("a transaction cannot be fetched") and `/health` has it in `lastError`; from the third whole pass that meets it `/health` says `catching-up` and the 24 h figures are `null`. A transaction already on record that is only to be read again (for its seat's wallet, or because something older came late) is let go after 20 passes, so that newer ones do not wait (after one more pass each later time): `ALARM` in the log, what is told of it stays, and it is asked for again every ten minutes (`owed:<signature>` in `meta`) and read when the node hands it out. Until then its row is missing or as it was, and `/ready` does not say so.
**A broke seat's close by the pool (CloseUnder sends Core Op 12).** One rule: the row says what the transaction itself proves. Only the seat's wallet can be named elsewhere, by another transaction or by the seat's account, and it counts only if the seat's address comes from it.
- `trader` is the wallet of the seat that the call names. Is that wallet not known, there is no row, only an `unresolved_fill` event (`detail.unknown: ["row"]`).
- `side` and `price` are always `null`. Core logs nothing, the call names no side, and there was no trade that had a price. `fee` is 0: no trade fee was paid.
- `size` (contracts) is the controller's log line `EVT_UNDER`, if it stands before the validator's "Log truncated"; behind that marker no line counts (a shorter one can still be written there by somebody else). Otherwise it is `null`, and an
  `unresolved_fill` event beside the row says so (`detail.unknown: ["size"]`). A node can answer with less of the log one time and more the next. Once a row has its size, a later answer with less does not take it away, and a row without one gets it when the transaction is read again and the answer has the line (a new file reads it twice, a complete one usually once); row, event and what is told change together.
  A size that an answer proved while the seat's wallet was not known yet is kept with what is told (`detail.proven`), for the row that comes later.
- A row changes in place: `/lean/stream` has sent it once and does not send it again, neither when its size becomes known nor when a row under a seat's address goes under the wallet (a client that asks for that wallet does not get it from the stream). `/lean/trades` has it.
**A Core Op 12 that anybody sends directly, and a takeover (Core Op 15), never have a row.** Such a call names a portfolio but no wallet, and a portfolio's address can be closed and opened again by somebody else. It is told: `unresolved_fill` with the market, the portfolio and `detail.unknown: ["row"]`
(no market if the call names several). So a trader whose broke seat a stranger closes directly does not find that close in their history.
Neither is a trade: it counts in no volume and no trade count, here (`volume24hE6`, `trades24h`, `v` of a candle) and wherever a client sums the rows: skip a row with `is_liquidation` and no `price`. The row of a broke seat's close stays in the history of the wallet and among the liquidations.
A liquidation through the pool (CloseUnder with a Core Trade) is a trade and has side, size and price.
A fork past "confirmed": a signature is read at "confirmed". When a later listing lacks it, or names another slot for it, and the finalized chain shows that it is not where it was read (`getBlocks` / `getBlock`), its rows are removed; it is read again where it landed. Not covered, and nothing says so: a node that does not serve those two calls, or has lost the block after the dropped slot, leaves the rows as they were read; and the candles, the 24 h high, low and open, and the funding can come from a slot that was only read and then dropped (a price sample of it stays when the drop is not proven, or the indexer restarted since). A node that shows an account in the middle of a slot can give such a price too.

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
`reset` (the client is more than 1,000 rows behind, or its id is ahead of this file: read the lists again). `trade` and `market` carry an id `<trade>.<market>` (the row numbers reached);
a browser's `EventSource` resends it as `Last-Event-ID` after a drop and gets exactly the rows it missed, once, in order, also after an indexer restart. An id counts in one file only: after a change of the file a client with an old id can get rows twice or miss some, so it reads the lists again. 5,000 connections at most (503 then).
`beat` (`{"asOf","slot","passAgeMs","ws"}`, every 5 s to everybody and once on connect, no id): this server is alive, its websocket is `up|down|off`, its last chain pass is `passAgeMs` old. An SSE comment is invisible to a browser's `EventSource`, so without `beat` a page cannot tell a quiet market from a dead feed. `?trader=A,B` and `?market=X,Y` take up to 8 comma-separated values (a wallet and its seat accounts).

**Market accounts by one subscription.** The websocket holds 4 subscriptions, 5 with a maker's matcher account in the manifest (slot, logs of the Dex, logs of the Launcher, ONE `programSubscribe` on Core filtered to this Dex and the market size)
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
statements prepared once, an index for every read (newest first, so a request reads `limit` index entries).
