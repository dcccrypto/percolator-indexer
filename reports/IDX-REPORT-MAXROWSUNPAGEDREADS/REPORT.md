# IDX-REPORT-MAXROWSUNPAGEDREADS: PostgREST max_rows vs every src read (feat/v22-indexer 9d8a905)

Job J-20261210-IDX-REPORT-MAXROWSUNPAGEDREADS, 2026-12-10. Report only, no PR.

## Result

At 9d8a905 there is **one unbounded read left: `rpc("volume_24h_by_slab")` at `src/services/StatsCollector.ts:592`**.
With more than 1,000 markets traded in the last 24 h, the client gets 1,000 rollup rows (`Content-Range 0-999/*`), and
`market_stats` for every other market is never written. It is the **same** markets on every 5-minute cycle (the
`market_stats` row count stays at 1000 over 3 cycles), so their `volume_24h` / `trade_count_24h` stay stale forever, or
stay missing for a new market. Every other read is paged (all measured complete at 1,500-2,000 rows) or bounded by key/limit.

Reachability: devnet has 71 v2.2 markets, so the bug needs 14x more markets, all traded within a day. It is not
reachable today. No PR, because the code is in open PRs: StatsCollector.ts is in #396 and #464, and the SQL function
is redefined by #423 (also #387).

## Harness

`~/agent-worker/reports/idx-maxrows-unpaged-20261210/` (`run.sh`, `measure.mts`, `out/results.json`, `out/proxy.jsonl`).
It runs the real src functions through the real `@percolatorct/shared` getSupabase() client, then `proxy.mjs` (strips /rest/v1 and logs Content-Range and row counts),
then a real PostgREST 16.6 with `PGRST_DB_MAX_ROWS=1000`, then a scratch PG16 with all 26 migration files at 9d8a905 (0 failures).
Seeds are made with generate_series. A full run takes about 1 min after setup (30 s).

## (1) Inventory: every `.from(...).select(...)` / `.rpc(...)` in src at 9d8a905

| # | file:line | table | bound | measured at >1000 |
|---|---|---|---|---|
| 1 | src/services/StatsCollector.ts:592 | rpc volume_24h_by_slab | **UNBOUNDED** (set-returning RPC, no ORDER BY, no range) | **1000 of 1500** |
| 2 | src/services/StatsCollector.ts:492 | markets (metadata refresh candidates) | bounded `.limit(60)` by design (converges over passes) | n/a |
| 3 | src/db/marketRows.ts:76 | markets | paged, keyset on slab_address, stops only on empty page | 1500/1500, 3 req |
| 4 | src/db/storedLegs.ts:65 (fetchStoredLegs :23 + fetchStoredLegsMany :100) | trades | paged, keyset on id + count=exact check | 1500/1500 both |
| 5 | src/lpVault/store.ts:318 loadEvents | lp_vault_events | paged .range, stops on empty page, 10k refusal | 1500/1500 |
| 6 | src/lpVault/store.ts:423 loadEventsMany | lp_vault_events | paged .range per 100-key chunk | 2000/2000 |
| 7 | src/lpVault/store.ts:363 listOpenPositions | lp_vault_positions | paged (.range); **excluded: #354** | - |
| 8 | src/lpVault/store.ts:386 listOpenPositionsMany | lp_vault_positions | paged (.range); **excluded: #354** | - |
| 9 | src/lpVault/store.ts:341 loadPosition | lp_vault_positions | by key, maybeSingle | n/a |
| 10 | src/lpVault/store.ts:468 loadCursor | lp_vault_sync_cursor | by key, maybeSingle | n/a |
| 11 | src/db/traderNetPosition.ts:86 | trades | **excluded: #349** | - |
| 12 | src/db/tradeCursor.ts:38 | trade_indexer_cursor | **excluded: #358** | - |
| 13 | src/db/insertTradeRow.ts:219 | trades upsert ... RETURNING | not capped (PostgREST caps reads, not mutation RETURNING) | 1500/1500 keys |
| 14 | src/db/insertMarketRow.ts:109 | markets | by key (slab_address), maybeSingle | n/a |
| 15 | src/db/insertMarketRow.ts:174 | markets update RETURNING | by key (slab_address) | n/a |
| 16 | src/scripts/cleanup-corrupted-stats.ts:38 | markets | paged, keyset on slab_address | 1500/1500 found + fixed |
| 17 | src/scripts/backfill-price-zero-trades.ts:208 | trades | paged .range, stops on empty page (fixed by #348) | not run (needs RPC); code read |
| 18 | src/scripts/backfill-price-zero-trades.ts:327 | trades update RETURNING id | by key (id), one row | n/a |
| 19 | src/scripts/backfill-price-zero-trades.ts:348 | trades | head count only | n/a |
| 20 | src/index.ts:192, :257 | markets | head count only | n/a |
| 21 | src/index.ts:325 | markets | `.limit(1)` | n/a |

All other `.from(` calls in src (insertV22Events.ts:73, skippedSignatures.ts:96, store.ts:305/352/457/481, tradeCursor.ts:57,
StatsCollector.ts:652/1121/1267/1281/1294, insertMarketRow.ts:81, insertTradeRow.ts:57) are writes that return no rows.
No src file imports a DB read helper from @percolatorct/shared (only getSupabase), and there is no direct pg/postgres client.

## (2) Unbounded read measured: U1 volume_24h_by_slab -> market_stats

Seed: N markets, 2 fills of size 3 each in the last hour (real volume_24h = 6 and trade_count_24h = 2 per market), plus a stale market_stats row
(999 / 77) for each market. Then the real `StatsCollector.syncVolumeForAllDBMarkets()` runs.

| case | real rollup rows | rows client saw | market_stats updated | left stale | real total vol | stored total vol |
|---|---|---|---|---|---|---|
| 1500 markets | 1500 | **1000** (`Content-Range 0-999/*`) | 1000 | **500** | 9,000 | **505,500** |
| 900 markets (control) | 900 | 900 | 900 | 0 | 5,400 | 5,400 |
| 1500 new markets, no prior row, 3 cycles | 1500 | 1000 | rows 1000, 1000, 1000 | **500 never get a row** | - | - |

What it feeds: `market_stats.volume_24h` and `trade_count_24h`. These are the only writers of those columns (collect() does not write them),
and `markets_with_stats` joins them (supabase/migrations/20260726192000_view_metadata_source.sql:23-26), which the app uses for market list volume and sorting. The wrong value written is "nothing". For each market past the 1000th:
- a market that had a row keeps its last value indefinitely (here 999 instead of 6, inflating the network total 56x). If it had been active and went quiet, its
  old 24 h volume shows forever.
- a new market shows no stats row, so the app shows 0 or missing volume.
Which 1000 survive is decided by the HashAggregate order (the function has no ORDER BY), and it was stable across cycles, so the same markets starve every time.
It does not affect positions, LP cost basis, trades or discovery. It is not a fund-movement path; it is display/ranking stats.

Fix (for #423, which already redefines the function): add `ORDER BY slab_address` in the function and page the RPC call with
`.range()` until an empty page, or return one jsonb row. Also add a test with a max_rows-capped fake.

## Side finding (not max_rows)

`cleanup-corrupted-stats.ts` step 2 throws after step 1 succeeds. It selects `total_open_interest, insurance_balance, c_tot` from `markets`,
and those columns are not on `markets`, so PostgREST returns an error (the script prints `[object Object]`). This was known from the 2026-11-22 harness, and it is a manual script.

## (3) Production setting

`supabase/config.toml:18` `max_rows = 1000` is the Supabase CLI local-dev config (added in #190 on 2026-07-26, never changed).
The hosted project's API "Max rows" is set in the dashboard (or `supabase config push`), and migration auto-deploy does not apply it. So the
**production value is unknown** from the repo. The Supabase hosted default is also 1000. If prod were lower (e.g. 500), the paged reads
above still complete, because they stop only on an empty page; #349 and #358 cover the remaining short-page-stop sites.
