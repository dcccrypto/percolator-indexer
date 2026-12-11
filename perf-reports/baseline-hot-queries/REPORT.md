# Baseline hot queries: 3 statements on 1M trades (scratch PG16)

Job J-20261211-IDX-PERF-REPORT-BASELINEHOTQUERIES3. Base `feat/v22-indexer` 4c17b26. Report only: no migration change, no PR.

## Result

| # | Statement (source) | Index used | Baseline intended? | p50 / p95 (pooled, warm) | p50 / p95 (new conn per run) |
|---|---|---|---|---|---|
| S1 | trade upsert, 10-row batch, 5 new + 5 dup (`src/db/insertTradeRow.ts:211-219`) | arbiter `uq_trades_sig_asset_leg` | yes (v17_baseline:111, rebuilt NULLS NOT DISTINCT in 20260903120000) | 0.399 / 0.895 ms | 2.314 / 8.743 ms |
| S2a | position lookup, hottest tuple, 425 rows (`src/db/traderNetPosition.ts:84-93`) | Index Only Scan `idx_trades_position_lookup_cover`, 0 heap fetches, 116 buffers | no: the baseline had only `idx_trades_trader_created`; the cover index comes from 20261115120000 and is the intended one now | 0.192 / 0.194 ms | 0.370 / 0.464 ms |
| S2b | position lookup, median tuple, 1 row | same, 5 buffers | same | 0.034 / 0.055 ms | 0.213 / 0.288 ms |
| S3 | 24h volume rollup `volume_24h_by_slab('devnet')` (`StatsCollector.ts:592`, fn in 20260726180000) | Index Only Scan `idx_trades_volume_24h` (32.7k rows, 380 buffers) + HashAggregate | no: the baseline only had `brin_trades_created_at` / `idx_trades_network`; the partial index comes from 20261115120000 and is the intended one now | 72.8 / 82.0 ms (X6 fn arm) | 104.0 / 121.9 ms |

p50/p95 are over 5 timed runs (p95 is nearest-rank, so it is the max of 5); pooled = one backend, 1 untimed warm-up,
as PostgREST's pool. The Mac mini load average was 19-23 throughout (other jobs), so treat sub-ms differences as noise.
All numbers are server `Execution Time` from `EXPLAIN (ANALYZE, BUFFERS)`.

Plans (full text in `out/*.plans.txt`):

- **S1**: `Insert on trades` / `Conflict Resolution: NOTHING` / `Conflict Arbiter Indexes: uq_trades_sig_asset_leg` /
  `Tuples Inserted: 5, Conflicting Tuples: 5` / `Function Scan on json_populate_recordset`. Warm: FK trigger
  `trades_slab_address_fkey` 0.05 ms for 5 calls. On a fresh connection the FK trigger dominates
  (3.4-5.3 ms, once 625 ms on the very first cold run), because the RI check plan is prepared per backend.
- **S2**: `Limit -> Index Only Scan using idx_trades_position_lookup_cover`, Index Cond on all 4 equality columns,
  `Filter: tx_signature <> ...`, no Sort (ORDER BY id is served by the 5th key column), `Heap Fetches: 0`.
- **S3**: the SQL function is not inlined (it has `SET search_path`), so the outer plan is just `Function Scan`.
  auto_explain (nested, NOTICE) shows the body plan: `HashAggregate (Group Key: slab_address) -> Index Only Scan
  using idx_trades_volume_24h, Index Cond: network = $1 AND created_at >= now() - 24h, Heap Fetches: 13`.
  Same plan as the body run with a literal. About 75 % of the time is the aggregate (numeric `SUM(ABS(size))`
  over 32.7k rows), not the scan (scan 9-24 ms of 34-89 ms).
- Function vs body (X6, interleaved, 7 runs each): fn p50 72.8 ms vs body p50 87.6 ms. No measurable function overhead.

## Counterfactual: baseline indexes only (X5, X6)

The two 2026-11 indexes dropped inside a rolled-back txn:

| | with the 2026-11 index | baseline only | baseline plan |
|---|---|---|---|
| S2a | 0.192 ms p50 | 36.1 ms p50 / 39.1 p95 (~190x) | BitmapAnd of `idx_trades_trader_created` (7.5k rows) and `idx_trades_slab` (78k rows), Bitmap Heap Scan, Sort by id |
| S3 (BRIN freshly summarized) | body 87.6 ms p50 | 130.8 ms p50 / 146.1 p95 (X6 brin arm) | Bitmap Heap Scan via `brin_trades_created_at`, 13.2k-row lossy bitmap, 1,323 buffers vs 380 |
| S3 (BRIN widened, see below) | | 1,689 ms p50 / 1,870 p95 | BRIN returns 348k rows, 908k removed by recheck, 38k buffers read |

So the cover index buys ~190x on S2, while the volume index buys only ~1.5x on S3 as long as the BRIN stays tight.
The aggregate, not the index, is the floor for S3.

**BRIN widening (found by accident, reproducible):** after 120k rolled-back inserts with `created_at = now()`, 273 of
290 BRIN ranges had max = the insert time (`brin_page_items`, kept in `out/X5-baseline-only-widenedbrin.plans.txt`).
VACUUM does not shrink BRIN summaries; only a REINDEX or desummarize did. Any write that lands a new-timestamp row in
an old page (free space after `prune_old_trades` DELETE, rolled-back inserts, updates) does this in production too.
Today nothing reads through the BRIN in the 3 hot statements, so it is harmless; it is not a safe fallback for S3.

## Index list (sizes at 1M rows, clean run before any bloat; `out-run1-contaminated-after-X3/index-usage-base.txt`)

Heap 289 MB, all trades indexes 966 MB (3.3x the heap).

| Index | Size | Used by the 3 hot statements | Note |
|---|---|---|---|
| idx_trades_position_lookup_cover | 346 MB | S2 | Largest object (1.2x heap); INCLUDE tx_signature (88 chars) is needed for the `<>` filter and the select list. Keep. |
| uq_trades_sig_asset_leg | 166 MB | S1 arbiter | Required by the ON CONFLICT target. Keep. |
| idx_trades_slab | 119 MB | no | unused by any indexer SQL (git grep src). |
| idx_trades_network | 119 MB | no | unused by any indexer SQL. With one network value it is (const, slab, created_at DESC) = idx_trades_slab plus a constant; one of the two is redundant for any reader that filters on slab. |
| idx_trades_trader_created | 90 MB | no | unused by any indexer SQL; S2 used it only in the baseline-only counterfactual. |
| idx_trades_volume_24h | 89 MB | S3 | Keep; worth ~1.5x over a tight BRIN, much more over a widened one. |
| trades_pkey | 38 MB | no (`ORDER BY id` in S2 uses the cover index) | PK; keep. |
| brin_trades_created_at | 24 kB | no | free; see widening above. |

**Unused by the hot path: 328 MB** (idx_trades_slab + idx_trades_network + idx_trades_trader_created, 34 % of index
bytes). Write cost they add (X2, 10-row upsert, interleaved, pooled): 1.471 ms p50 with them vs 0.916 ms p50 without
(-38 %). The 20k-row bulk insert A/B (X3) was too noisy under load 20+ to call (7.9-12.7 s both arms).
They are NOT proven droppable: the app / launch frontend (recent trades per market, trader history) may read through
them, and that is outside this repo. Candidate follow-up: audit launch reads of `trades`, then drop
`idx_trades_network` or `idx_trades_slab` (119 MB) first, since with a single network value one covers the other.

**Missing index: none.** Each hot statement already gets an index-only scan or the arbiter it needs. The remaining S3 cost
is the numeric aggregate; the lever there is a pre-aggregated rollup, not another index.

## Dataset

`seed.sql`: 50 markets, 20,000 traders (skewed: top trader ~0.7 %), 1,000,000 trades over 30 days in created_at order,
10 % of txs with 2-3 legs, 20 % on assets 1-3, 1 % liquidation markers (NULL size), network all `devnet`.
33,128 rows in the last 24h. Seed time 8 min 15 s for the insert (with all 8 indexes in place) + VACUUM ANALYZE.
No earlier seed script existed: branch agent/J-20261210-IDX-PERF-REPORT-BASELINEINDEXFIT had no commits.

## Rerun

```
cd perf-reports/baseline-hot-queries
bash setup.sh ../..                     # initdb PG16 at /tmp/idx-hotq-1211 (port 55661), stub.sql, all 25 migrations
/opt/homebrew/opt/postgresql@16/bin/psql -h /tmp/idx-hotq-1211 -p 55661 -U postgres -X -d hotq -v ON_ERROR_STOP=1 -f seed.sql   # ~8.5 min
bash bench.sh out base                  # S1/S2a/S2b/S3/S3body x5, per-connection and pooled; index usage + sizes
bash baseline-only.sh out               # X5 counterfactual
bash ab.sh out                          # X6 fn vs body vs BRIN, interleaved
bash extra.sh out                       # X1-X3 (X3 leaves dead tuples and widens the BRIN; it VACUUMs, then REINDEX the BRIN before X5/X6)
/opt/homebrew/opt/postgresql@16/bin/pg_ctl -D /tmp/idx-hotq-1211/data -m fast stop
```

`out-run1-contaminated-after-X3/` is the first full pass. Its S1/S2/S3 bench numbers and index sizes were taken before
X3, so they are clean; its X4/X5 were taken after X3 and are kept only as the BRIN-widening evidence.
`out/` is the final pass after VACUUM + BRIN REINDEX.

## Doubts

- Host load 19-23 for the whole run; the ordering of the results is stable but single-digit-ms absolute numbers are not.
- The upsert is run as `INSERT ... SELECT FROM json_populate_recordset ... ON CONFLICT DO NOTHING RETURNING`, the shape
  PostgREST generates, not PostgREST itself. RLS is not in play (service_role bypasses it; the run is as postgres).
- Synthetic distributions; real devnet has far fewer rows (see the other indexer harness memories), so this is the 1M-row
  projection, not today's load.
