# Cold lot_exp cache on the REAL startup backfill path vs devnet history (2026-12-12)

Job J-20261212-IDX-REPORT-COLDLOTBACKFILLDEVNET. Report only: no mispricing found, so no PR. Base `feat/v22-indexer` fd753aa (d55fbca + #483, a test-only change); dist built with tsc.

## Verdict

- **0 rows stored at lot 0.** 566 rows across 9 cold startups on 5 lot>0 markets (lot 4/2/4/4/2).
- **0 rows differ between cold and warm.** Every stored column was compared except id/created_at. 566 = 566, 0 only-cold, 0 only-warm.
- **0 held, 0 skipped** in both modes. No lot hold line; `skipped_signatures` is empty in all 18 runs.
- **The cold path costs exactly +1 RPC read per market per process.** That is one `getAccountInfo` of the market account (cold 13 market reads vs warm 4 over 9 windows; the other 4 are tag-44 fallback price reads, made in both modes). Total RPC calls: cold 1,148 vs warm 1,139 = +9 = 1 per startup.
- **Independent check.** `compare.mts` (own base58 and spec FILL/REDUCE decoders, no indexer code) on all cold rows: 554/558 TradeCpi fill rows exact (`price == price_e6/10^(6+lot)`, size, side; plus 4 liquidation markers). The 8 non-exact rows (4 fills + 4 tag-44 reduces) are already-known issues, and all are at per-token scale (row/per-token ratio 0.82–1.0; lot-0 would be ×10^lot):
  - 4 × T44: tag 44 is priced from the current slab effective_price, not reduce_event (2T8QSuBw, 3atauCqp on A8Xs; 4oq2hi6M, 2Gxu9GsT on GtUe).
  - 4 × phantom zero fill: #388, still open (36uqXXiT, 4HMi5a7n, 8h8wYtnv on 6Ypp; 2jNvvugj on 7f52).
- Scoped baseline: `npx vitest run tests/lotScale-batch-hold.test.ts --maxWorkers=4` gives 2/2 passed.

## Markets, lot exps, signature windows

Wrapper `6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM` = vendored SDK `PROGRAM_IDS_DEVNET_V22.percolator`. lot_exp comes from SDK `lotExpOfMarketV22` on the **live** account bytes (one `getMultipleAccounts`, out/live.json).

| window | market | lot | txs in window | oldest sig | newest sig (cutoff) | rows cold/warm | market reads cold/warm |
|---|---|---|---|---|---|---|---|
| A8Xsw0 | A8XsQeov | 4 | 100 | 4B5dNw73Mf… | 4r9hqfdBHK… | 99/99 | 1/0 |
| A8Xsw1 | A8XsQeov | 4 | 100 | 5dbGqRPR8v… | 3JRKUAeA6t… | 100/100 | 1/0 |
| A8Xsw2 | A8XsQeov | 4 | 55 | 2TEkNCQ626… | 2vycE1FpYm… | 55/55 | 3/2 (2 tag-44) |
| GtUew0 | GtUe5hYy | 2 | 100 | 56qfRirHVx… | 5KijyRZ5cL… | 99/99 | 1/0 |
| GtUew1 | GtUe5hYy | 2 | 100 | 5uK9GjPT4w… | 2htfJtYK2J… | 100/100 | 3/2 (2 tag-44) |
| GtUew2 | GtUe5hYy | 2 | 18 | 3o2pac9iDX… | 4NCGVXiWmz… | 18/18 | 1/0 |
| 6fonw0 | 6fonYScx | 4 | 82 | 26iD8ZpTfc… | 5pmcUSNoBf… | 81/81 | 1/0 |
| 6Yppw0 | 6YppKdUi | 4 | 10 | 4NobxGEpFi… | 36uqXXiT6J… | 10/10 | 1/0 |
| 7f52w0 | 7f52gFQc | 2 | 5 | 624u1uy2jB… | 2jNvvugjjW… | 4/4 | 1/0 |
| **total** | 5 markets | | **570** | | | **566/566** | **13/4** |

The full sigs are in out/diff.json (`windowFirst`, `windowLast`) and out/plan.txt.

## How it ran

- **One fresh node process per startup.** The real `dist` `TradeIndexerPolling.backfill()` runs `runBackfill` → `indexTradesForSlab(slab, 100)`. There is no poll loop and no StatsCollector. The script asserts the cache is cold at process start (`knownLotExp` null on slots 0-3).
  - Warm = the same process shape, but `noteLotExps(market, live bytes)` runs before `backfill()`. That is exactly what a StatsCollector sweep does.
- **Store:** real PostgREST 16.6 → scratch PG16 with every `supabase/migrations` file applied (0 failures). Tables are truncated before each run.
- **Chain.** A local JSON-RPC serves the recorded devnet fill corpus of 6kpg (740 txs, idx-trader-netpos-vs-chain-20261122). Each window reveals every tx up to its cutoff, so the backfill's own `getSignaturesForAddress(limit 100)` returns a real newest-100 slice of that market's history ("the process started right after the cutoff tx").
  - Windows tile each market's history with no overlap, so all 570 corpus txs of the 5 lot markets are backfilled cold exactly once.
  - Market accounts are served from the live bytes.
- **Live devnet reads** (public api.devnet.solana.com, read-only):
  - 1 `getMultipleAccounts`
  - 6 `getSignaturesForAddress`, plus 1 × 429
  - 9 `getTransaction`
  - The 9 window-cutoff txs refetched live are identical to the recorded ones (slot, logs, inner ixs, return data, ixs): 9/9 (out/live-txsample.json).
- **Why not the live newest-100 directly.** A startup backfill run against live devnet today would see only **4 fills across all 5 lot markets**: 6Ypp has 4, the other four have 0, and the windows are all cranks (out/live-sigs100.json). 6kpg has been idle since slot 521,701,959. Public devnet getTransaction is about 9/min. The window replay is how to reach 500+ real fills.

## Not covered / caveats

- **Only the TradeCpi fill path is tested.** The window counts the 100 newest *corpus* txs (fills, tag 44 and liquidation markers). The real 100-sig window also contains cranks, which the backfill parses and drops; that does not change the lot path.
- **Matcher contexts are not served** (as in every replay), so sizes are the matcher-request upper bound. In both modes that is about 1 `getAccountInfo` per tx, which is why getAccountInfo is ~100 per window.
- **One market per startup** (markets table = 1 row). The lot cache is per market, so a multi-market backfill costs the same +1 read per market.
- **No market-read faults injected.** The hold path is already measured by IDX-REPORT-LOTSCALECOLDPOLLREAL (K=2/6).
- **No overlap with other jobs.** Lot scale vs SDK lot and ingest lag were not examined.

## Files

- `harness/`: env.sh, pg.sh, prest.sh, apply.sh, stub.sql, mkjwt.mjs, fakeRpc.ts, driver.mts (backfill-only), run.sh `<name> <cold|warm> <market> <cutoff>`, runall.sh, plan.mjs, diff.mjs, compare.mts (independent), live.mjs, sigs100.mjs, txsample.mjs.
- `out/`: live.json, live-sigs100.json, live-txsample.json, plan.txt, runs/<window>-<mode>/{result.json,driver.log,skipped.jsonl,cursors.jsonl}, diff.json, union-cold.json, compare-cold.json. The "skipped: 1" in compare-cold.json is an artifact: the union file was read as a skipped list. The DB `skipped_signatures` is 0 rows in all runs.
- Rerun (~6 min): `pg.sh start; node mkjwt.mjs $D; apply.sh; prest.sh &; runall.sh; node diff.mjs out`. Then, from a worktree with node_modules, run `npx tsx compare.mts out/union-cold.json out/chainlot-live.json out/compare-cold.json`.
