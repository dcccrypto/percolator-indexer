# trades.price readers vs mixed price_lot_exp (NULL per-lot + 0 per-token) on one market

Report only. No PR, no src edits, no hosted DB. Local PG16 only.
Refs: indexer `origin/feat/v22-indexer` fa49b0e (25/25 migrations applied clean); launch `origin/feat/v22-app` 7e1fb411 (read only, `git show`).
Harness: `~/agent-worker/reports/J-20261213-IDX-REPORT-PRICELOTEXPNULLMIX/` (copies of the scripts are under `harness/` next to this file).

## Verdict

No indexer bug. Every indexer reader of `trades` is size-only and gives the right answer (×1). The unit errors are all in percolator-launch readers that ignore `price_lot_exp`:

- volume readers under-count every ple-0 row by 10^k;
- the market trade list shows ple-0 rows 10^k too low;
- the dashboard trade list shows NULL rows 10^k too high.

A backfill of the NULL rows does **not** fix the volume readers, because the rows they get wrong are the ple-0 rows, not the NULL ones. Backfill option P makes volume worse. The fix needs per-market k in the launch readers. Launch is frozen, so I opened no PR.

Since migration 20261120210000 is more than 7 days old, the 24h and 7d windows of a lot market now contain only ple-0 rows. So `/api/stats` 24h, the 24h/7d leaderboard and the B-type trader stats are ×10^-k, with no mix left. The mix lives on in the all-time leaderboard, the trader stats and both trade lists, because `cleanup_old_trades` (365 d default) has no caller.

## 1. Reader census

"ple" = reads `price_lot_exp`.

| repo | file:line | reader → surface | ple | NULL handling | measured factor (k=6) |
|---|---|---|---|---|---|
| indexer | supabase/migrations/20260726180000_volume_rollup_fn.sql:19 `volume_24h_by_slab` → src/services/StatsCollector.ts:592 → market_stats.volume_24h | no (no price) | n/a | ×1 (39,000,000 Q = truth) |
| indexer | src/db/storedLegs.ts:64, src/db/traderNetPosition.ts:85 | no (no price) | n/a | n/a |
| indexer | supabase/migrations/20260726120000_v17_baseline.sql:169 `cleanup_old_trades` | no | delete by age, no caller | n/a |
| indexer (writer) | src/scripts/backfill-price-zero-trades.ts:207/322 | no | UPDATEs `price` only; ple is left as it was | writer, see §4 guard |
| launch | app/lib/indexer-db.ts:576 `queryStatsAggregate` → /api/stats volume24h | no | `size×price/1e6` = per-lot notional: NULL ✓, ple 0 ×10^-k | M6 part ×0.231 (25.55 of 110.50) |
| launch | indexer-db.ts:651/667/683 (+ ORDER BY :659/:675/:690) `queryLeaderboard` 24h/7d/alltime → /api/leaderboard | no | same | trader A (NULL rows) ×1, trader B (ple 0) ×1.0e-6. Rank inverted: B (84.95 true) shown below A (25.55) |
| launch | indexer-db.ts:809 `queryTraderStatsAggregate` → /api/trader/[wallet]/stats | no | same, price rounded to 1e-6 first | A ×1 (26,050,000 µUSD); B "84" µUSD vs 84,950,000, ×0.99e-6 |
| launch | app/app/api/leaderboard/route.ts:94/111, trader/[wallet]/stats/route.ts:169/180 (Supabase fallbacks) | no | same formula | not run (fallbacks); same arithmetic |
| launch | indexer-db.ts:112 `queryTrades` → components/trade/TradeHistory.tsx:189 `tokenUsdOfLotUsd(price, lotExp)` | no | ÷10^k on every row: NULL ✓, ple 0 ×10^-k | newest (last) price shown 3.2e-12 vs 3.2e-6 (×1e-6) in the transition case |
| launch | indexer-db.ts:923/935 `queryTraderTradesPage` → components/dashboard/TradeHistory.tsx:270 (raw) | no | raw: NULL ×10^k, ple 0 ✓ | A rows 2.0–2.6 vs 2.0e-6–2.6e-6 (×1e6) |
| launch | trader/[wallet]/trades/route.ts:136/151 (fallback) | no | raw | same as above |
| launch | indexer-db.ts:196 `LOT_NORMALIZED_PRICE_SQL` in `queryCandlesAggregated` (:293) → /api/candles | **yes** | ple set → ÷10^ple. NULL → midpoint rule vs today's anchor; anchor null / lot unknown → NULL stays per lot | with anchor ×1. Without an anchor, 6 legacy bars ×1e6 (o/h/c 2.1–2.6). Last close ×1 (transition) / ×1e6 (interleaved) |
| launch | indexer-db.ts:383 `queryLastTradeSeed` → /api/candles | **yes** | same rule | anchor ×1. No anchor: ×1 (transition) / ×1e6 (interleaved: 3.2) |
| launch | app/lib/chart/trade-feed.ts:81/84, `feedPrice` :121 → live `trades:<slab>` | **yes** | ple 0 → exact; NULL → raw + `priceLotExp:null` (candlesApiProvider.ts:142 classifies it against the bar close) | ple-0 last row exact; NULL last row emitted raw 3.2/null as designed |
| launch | indexer-db.ts:161 `queryTradesForCandles`, :853 `queryTraderStatsRows` | no | raw | dormant (no served route) |
| launch | app/app/api/markets/route.ts:630 `qToUsd(volume_24h, last_price)` | n/a, not a trades.price reader | size × chain mark | out of scope (lot-unit question for Q×per-token mark not checked here) |

Launch reader files are byte-identical to 6a077c4a and 983ac59a (the 12-10 and 11-22 runs), so this re-confirms both earlier runs on new heads. The only new point is the mixed-market measurement.

## 2. Mixed fixture and measurements

`scripts/seed.sql`: market M6 with lot_exp 6, 13 fills i=0..12, true per-token price (2+0.1i)·1e-6 and size i·0.5 lots (i=0 gets 0.25 lots and is 30 h old). Legacy rows (NULL) store the per-lot price 2+0.1i and belong to trader A. Current rows (ple 0) store the per-token price and belong to trader B. M0 is a lot_exp-0 control with 2 NULL and 2 ple-0 rows at $150.

- **transition**, the real shape: NULL rows are 20–15 h old, ple-0 rows 6–1 h old.
- **interleaved**: alternating rows with the newest row NULL. No current writer can produce this (§4 guard). It is a worst case for last price.

Truth (`logs/truth_*.out`): M6 24h = $110.50 (NULL part $25.55 transition / $69.50 interleaved), last price 3.2e-6, M0 = $600, all markets $710.50.

| reader | transition result | truth | factor | interleaved result | factor |
|---|---|---|---|---|---|
| indexer volume_24h_by_slab M6 | 39,000,000 Q / 12 | same | ×1 | same | ×1 |
| /api/stats queryStatsAggregate (all mkts) | 625 (M6 part 25.55) | 710.50 (M6 110.50) | M6 ×0.231 | 669 (M6 69.5) | M6 ×0.629 |
| leaderboard 24h, A / B | 25.55 / 0.00008495 | 25.55 / 84.95 | ×1 / ×1e-6, rank wrong | 69.5 / 0.000041 (truth 69.5 / 41.0) | ×1 / ×1e-6 |
| trader stats B (µUSD) | 84 | 84,950,000 | ×0.99e-6 | 42 vs 41,000,000 | ×1.0e-6 |
| market TradeHistory, newest price | 3.2e-12 | 3.2e-6 | ×1e-6 | 3.2e-6 (newest is NULL) | ×1 |
| dashboard trades, trader A newest | 2.6 | 2.6e-6 | ×1e6 | 3.2 vs 3.2e-6 | ×1e6 |
| candles 1h, anchor 3.2e-6 | last close 3.2e-6, max 3.2e-6 | same | ×1 | same | ×1 |
| candles 1h, anchor null / lot unknown | first close 2.1, max high 2.6, last close 3.2e-6 | 2.1e-6 / 2.6e-6 / 3.2e-6 | legacy bars ×1e6 | last close 3.2 | ×1e6 |
| last-trade seed, no anchor | 3.2e-6 | 3.2e-6 | ×1 | 3.2 | ×1e6 |
| M0 control (k=0), all readers | 600 | 600 | ×1 | 600 | ×1 |

The "625" and "669" are the bigint-truncated `volume24hRaw` (625.55 → 625), which is a cents-level side effect and not the unit bug. General form for a lot market whose window holds per-lot notional N_null on NULL rows and N_new on ple-0 rows: notional readers return N_null + N_new·10^-k against a truth of N_null + N_new.

## 3. What a backfill changes (measured on the local fixture, `logs/launch_transition_backfill{L,P}.json`)

| option (k from chain) | rows changed | volume readers | market TradeHistory | dashboard trades | candles without anchor |
|---|---|---|---|---|---|
| L: `price_lot_exp := k` | 7 | unchanged (A ×1, B ×1e-6) | unchanged (doesn't read ple) | unchanged (×1e6 on legacy) | fixed |
| P: `price := price/10^k, ple := 0` | 7 | **worse**: A 25.55 → 0.00002555, stats 625 → 600 | legacy rows now ×1e-6 too | fixed | fixed |

So L is the safe backfill: it only helps the chart path. Neither option touches the main error, which is the ple-0 rows read without k. That needs per-market k in the launch SQL, either from a `trades.lot_exp` column written by the indexer or from a per-slab k join. The earlier 11-22 report has the proposed SQL and failing-first tests.

## 4. Backfill sizing method (no writes outside local)

`scripts/backfill_sizing.sql` is read-only. Load the chain lot_exp per (slab, asset_index) into `lot_k`; the DB stores none. Then:

1. Size = `count(*) WHERE price_lot_exp IS NULL AND price IS NOT NULL` grouped by k: `unit_fix k>0` (need a fix), `label_only k=0` (already per token), `unknown_k` (no chain lot_exp; cannot be fixed by formula), and `markers` (price NULL; leave them NULL per the `priceLotExpOf` contract, src/db/insertTradeRow.ts:162).
2. Guard: `null_after_switch` = NULL priced rows newer than their slab's first ple row. It should be 0. Anything else came from an old binary, from the column-missing fallback (insertTradeRow.ts:120-129) or from backfill-price-zero-trades.ts:320 (price-only UPDATE), and needs per-row review. Fixture: 0 for transition, 6 for interleaved (the guard catches it).
3. Per row: option L `price_lot_exp := k`. Option P is `price/10^k, 0`, which §3 shows is not recommended.

Fixture sizing: unit_fix k=6 7 rows (one of them older than 24 h), label_only 2, unknown_k 0, markers 0. I did not size the hosted DB; that needs a read-only run of the same file with the real lot_k.

## Commands

```
scripts/setup_pg.sh fa49b0e                      # PG16 127.0.0.1:55561, stub + 25/25 migrations
scripts/psql.sh -v scen=transition|interleaved -f scripts/seed.sql
scripts/psql.sh -f scripts/truth.sql              # truth + volume_24h_by_slab
cd harness && INDEXER_DATABASE_URL=postgres://postgres@127.0.0.1:55561/plx node run.mjs   # Node 25.6.1 type-strip, postgres.js
scripts/psql.sh -c "<lot_k temp + inserts>" -f scripts/backfill_sizing.sql
```
