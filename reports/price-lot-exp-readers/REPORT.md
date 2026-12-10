# J-20261210-IDX-REPORT-PRICELOTEXPREADERS: trades.price readers vs price_lot_exp, measured on 100k rows

**Report only. No PR**: no indexer-side reader of trades.price exists, so none is wrong. Every wrong reader is in percolator-launch.
- Indexer: 9d8a905 (feat/v22-indexer).
- Launch: feat/v22-app 6a077c4a. Every reader file is byte-identical to 983ac59a, the commit the J-20261122 report used: `git diff --stat 983ac59a 6a077c4a` over the reader files is empty.
- Scratch PG 16.14 + PostgREST 16.6, nothing hosted touched.

Harness: `~/agent-worker/reports/IDX-REPORT-PRICELOTEXPREADERS/`. Copy on branch `agent/J-20261210-IDX-REPORT-PRICELOTEXPREADERS` under `reports/price-lot-exp-readers/`.
Rerun:
```
bash harness/setup.sh <indexer worktree>     # 26/26 migrations (25 supabase/migrations + 1 migrations/), 0 failed; PostgREST 16.6 up
bash harness/q1.sh > logs/q1.out             # write/read of each ple state over real PostgREST + launch readers on the 3-row seed
bash harness/run100k.sh "oldest random"      # 100k seed x 2 modes -> logs/run100k-<mode>.json (~1 min each)
node harness/summarize.mjs logs              # logs/summary.txt
```

## 1. Writers (rg, read-only) and what a reader gets

| writer | sets price_lot_exp? |
|---|---|
| src/db/insertTradeRow.ts:170-187 `toDbRow` (single insert :57 and batch upsert :214). All of webhook.ts, TradeIndexer.ts, EventStreamService.ts and v22LogEvents.ts go through it | yes: `priceLotExpOf` (:162). A priced row gets **0** (per token). A marker (price null) gets **NULL**. An explicit value outside 0..15 is written as NULL |
| insertTradeRow.ts:120-130 PGRST204 fallback | **omits it** while the column is missing, re-probed every 5 min. The row gets a per-TOKEN price with ple NULL, which breaks the contract ("NULL = per LOT"). Latent: the live DB has the column (applied 2026-11-20) |
| src/scripts/backfill-price-zero-trades.ts:322-323 `.update({ price })` | **no**. It writes mark/1e6 (per LOT on a lot market) into rows whose price is 0. Current rows carry ple 0, so a rerun would label a per-lot price as per token. Manual one-off script that reads V0/V1 layouts. Latent |
| migrations (dedup DELETE, cleanup_old_trades) | n/a |

Measured on real PostgREST (logs/q1.out), lot_exp-6 market, true price 2e-6/token:
- A service_role POST takes every state: ple 0, null, omitted, 6, **16 and -1**. There is no CHECK constraint, so the 0..15 rule is enforced only in the writer.
- On read-back, an omitted ple comes back as `null`.
- anon reads get 401 and authenticated reads get 403 (42501). Only service_role or the raw-PG path can read price.
- volume_24h_by_slab over `/rpc` is size-only and does not depend on ple.
- SQL view of each state:

| state | `price/10^ple` | `price/10^COALESCE(ple,0)` (NULL treated as 0) |
|---|---|---|
| ple 0 | 2e-6 (right) | 2e-6 (right) |
| ple NULL, per-lot price | NULL | 2 (**x10^6**) |
| ple 6 | 2e-6 (right) | 2e-6 (right) |
| ple 16 | 2e-16 | 2e-16 |
| ple -1 | 20 | 20 |

## 2. Reader table (file:line) and measured error

The seed is 100,000 rows on 5 markets with 20k rows each:
- 2 markets with k=0, at $150 and $1 per token;
- k=2 at $0.5, k=4 at $0.01 and k=6 at $2e-6, all per token;
- 200 traders, 10 days, sizes 0.001 to 50 lots;
- 10% of rows have ple NULL and hold the per-LOT price; 90% have ple 0 and hold the per-token price;
- truth is kept in the side table `ple_truth`.

Two modes:
- **oldest**: the NULL rows are the oldest 10%. This is the realistic shape, because they were written before 20261120, so 24h and 7d hold 0 NULL rows.
- **random**: a random 10%.

| repo | reader (file:line) | reads ple? | NULL / ple 0 handling | measured error (oldest / random) |
|---|---|---|---|---|
| indexer | supabase/migrations/20260726180000_volume_rollup_fn.sql:31-39 `volume_24h_by_slab`, called at StatsCollector.ts:592 | no (size only) | n/a | **0 / 0 mismatches**, 5 slabs, over PostgREST |
| indexer | view markets_with_stats; storedLegs.ts:65 and traderNetPosition.ts:86 (no price column) | no | n/a | none (no price read) |
| launch | indexer-db.ts:576 `queryStatsAggregate` → /api/stats volume24h | no | NULL right, ple 0 **x10^-k** | **-50.04 % / -45.73 %** of 24h volume |
| launch | indexer-db.ts:651/667/683 `queryLeaderboard`; the same expression is the ORDER BY | no | same | 24h -50.04 / -45.72 %; 7d -50.10 / -45.06 %; alltime -45.13 / -44.95 %. Per trader -20 % to -83 %. Top-10 overlap with the true top 10 is **6-7 of 10**. The reported #1 is truly #2-#7 |
| launch | indexer-db.ts:805 `queryTraderStatsAggregate` → trader stats totalVolume | no | same | -45.13 / -44.95 % (per trader -36 % to -55 %). `tradesMissingPrice` reports 0, so the shortfall is invisible |
| launch | trader/[wallet]/stats/route.ts:169 select + :79-84 reducer (Supabase fallback; run over real PostgREST with max-rows 1000) | no | same | -45.55 / -45.42 %. 0 of 50 traders hit the row cap (max 553 rows) |
| launch | leaderboard/route.ts:91 `getSupabase()` (anon) + :145-150 | no | same formula | anon gets HTTP 401 on trades (q1), so this fallback cannot read at all against the indexer DB |
| launch | indexer-db.ts:112 `queryTrades` → components/trade/TradeHistory.tsx:189 `tokenUsdOfLotUsd(price,k)` | no | divides EVERY row by 10^k. NULL rows come out right, **ple 0 rows x10^-k** | k=2/4/6: **500/500** rows wrong (oldest), 453-456/500 (random), factor exactly 1e-2/1e-4/1e-6. k=0: 0 wrong |
| launch | indexer-db.ts:923/935 `queryTraderTradesPage` and trader/[wallet]/trades/route.ts:137 → components/dashboard/TradeHistory.tsx:270 (+ CSV :111) raw price | no | raw. **NULL rows x10^k**, ple 0 rows right | oldest: 0/4000 wrong (no NULL rows in the newest 100 per trader). random: **213/4000** wrong at x1e2/x1e4/x1e6 |
| launch | indexer-db.ts:190-205 + :280-303 `candleAggSql` / :371 `queryLastTradeSeed` → /api/candles | **yes** | ple set → price/10^ple. NULL → midpoint rule against the per-token anchor | with an anchor: **0/241 bad bars** on every market. With no anchor: 25 bad bars (oldest) or 241/241 (random) on k=2/4/6, worst x10^k. This path is not cached (`anchorDependent`) |
| launch | chart/trade-feed.ts:121-127 + tv/data/candlesApiProvider.ts:142 | **yes** | ple 0 → exact; NULL → classified against the bar close | right (J-20261122 3-row run; unchanged files) |

How the totals break down by lot_exp (logs/summary.txt, `SUM(|size|*price/1e6)`, the formula every launch volume reader shares):
- k=0: 0 % error.
- k=2/4/6 with only ple 0 rows (24h/7d, oldest mode): **-99 % / -99.99 % / -99.9999 %**, i.e. 10^-k.
- With 10 % NULL rows mixed in (alltime, or random mode): about **-89 % to -90 %**. The legacy 10 % is the only part counted.

The overall -45 % to -50 % depends on the seed. It equals the lot markets' share of true notional, which is about 50 % here. On a venue that trades only lot markets it tends to -90 % (with 10 % legacy rows) or -100 % (new data only).

PnL: no reader computes PnL from trades.price. The only PnL in launch's indexer-db.ts is `lp_vault` `realized_pnl_atoms` (:983-1004), which is a chain value. Fees (`trades.fee`) are written as USD at index time and are not affected.

## Verdict and fixes (launch only; no PR because launch is out of this job's scope and frozen)

There is one root cause, unchanged since J-20261122. The indexer writes per-token prices (ple 0) while `size` is in lots, and the DB stores no lot_exp per market, so the launch notional readers cannot rescale. The indexer readers are unit-safe.
- Smallest launch fix: multiply each row by `10^(k - COALESCE(price_lot_exp, k))`, using a per-slab k map (`unnest($slabs,$ks)`) in queryStatsAggregate, queryLeaderboard, queryTraderStatsAggregate and the trader stats reducer.
- Per-row displays should select price_lot_exp and divide only NULL rows. This applies to TradeHistory.tsx:189 and dashboard/TradeHistory.tsx:270/:111.
- A failing-first test for these is `harness/seed100k.sql` plus the asserts in run100k.mjs.
- Optional indexer enabler (not a bug fix): a `trades.lot_exp` column set next to ple in toDbRow. It would let SQL readers compute notional without the app's k map.

Latent indexer items, unreached today, no PR:
- (a) no CHECK on price_lot_exp: 16 and -1 are accepted;
- (b) the PGRST204 fallback writes a per-token price with ple NULL;
- (c) backfill-price-zero-trades writes a per-lot mark under ple 0.

## Doubts
- The seed's market prices and the k mix are synthetic. The 29/71 lot-market share on devnet comes from an earlier scan and was not re-measured. The error per lot market is exact (10^-k on ple 0 rows); the overall percentage depends on the mix.
- The launch route reducers were not run in Next. The trader-stats reducer was copied into run100k.mjs; the leaderboard fallback was reasoned from the 401.
