# lp_vault_events / lp_vault_positions query plans on real Postgres (1M events, 100k positions)

Base: feat/v22-indexer fd753aa. Launch reads: percolator-launch origin/feat/v22-app 111c059a (read only).
Job J-20261213-IDX-PERF-REPORT-LPVAULTQUERYPLANSREALPG, 2026-12-13. Report only, no PR.

## Verdict

- Point reads and single-row writes are fast and use the right index (0.04-0.7 ms).
- The slow part is **OFFSET paging** in `loadEvents`, `listOpenPositions` and `listOpenPositionsMany`. Each page re-reads every earlier row, so the cost grows with the square of the page count. On the hot vault this costs 1.4 s, 12.6 s and 49 s on PG16.
- On PG16, `listOpenPositionsMany` also does a **Seq Scan + external-merge Sort** from page 50 on. `registry = ANY(...)` is only a Filter there; the Index Cond is `network` alone.
- **No new index fixes OFFSET.** Keyset paging (a code change in `src/lpVault/store.ts`) does, and it needs no new index. Measured gains: 8.3x, 6.8x and 4.5x.
- Optional partial index `(network, registry, user_wallet) WHERE lp_shares > 0 OR onchain_lp_shares > 0` (8.4 MB) on top of keyset paging: listOpenPositions 12.6 s -> 1.0 s, listOpenPositionsMany 49 s -> 3.9 s. Cost: it blocks HOT updates on every position write that changes `lp_shares`, which is 2.4x the WAL records and 2.6x the WAL bytes per position upsert.
- Do not add a wider events index `(network, registry, user_wallet, slot, signature, ix_index)`. It is 243 MB, gives 0 read gain (the existing index plus an incremental sort already stops early) and adds +17 % WAL records per event insert.
- Keep both existing indexes. `idx_lp_vault_events_position` serves loadEvents and loadEventsMany, at about 325-410 B WAL / 1.3 WAL records per event insert. `idx_lp_vault_positions_market_user` is the only index for the app's earn-position read (0.07 ms). It leaves position-upsert WAL unchanged within noise, but those upserts dirty about 5k pages with it vs about 30 without, and take 1.4-2.2x longer in the same round. The cause was not isolated.

## Setup

- PG16.x (Homebrew postgresql@16) plus a PG18 cross-check (postgresql@18, which includes PG17's btree IN-list changes). No PG17 binary was on the host.
- Each cluster is a throw-away cluster with fsync off and shared_buffers 256 MB, work_mem left at the 4 MB default. `stub.sql` (Supabase roles) is applied, then all 25 `supabase/migrations/*.sql`, each in one transaction (`setup.sh`).
- Seed (`seed.sql`, deterministic):
  - Totals: 1,005,545 events and 100,000 positions, 64,869 of them open.
  - 60 registries with a Zipf s=1.3 share of positions. Top 3 registries: 33,802 / 13,728 / 8,104 positions; the top registry has 352k events.
  - Wallets come from an 80k pool, weighted, so market makers sit in many vaults.
  - Events per position follow a truncated Pareto: median 2, p99 113, max 8,666.
  - Events are inserted in slot order, so one position's history is scattered over the heap the way it arrives in production. Positions are inserted in random heap order.
  - Sizes: events heap 405 MB, events pkey 156 MB, `idx_lp_vault_events_position` 209 MB; positions heap 30 MB, positions pkey 17 MB, `idx_lp_vault_positions_market_user` 17 MB.
- Method (`bench.sh`): 5 runs of `EXPLAIN (ANALYZE, BUFFERS)` per statement; the table shows the median. Reads are wrapped in `json_agg` the way PostgREST wraps them. Writes use PostgREST's `json_populate_recordset ... ON CONFLICT` shape inside BEGIN/ROLLBACK. Paged readers are run page by page, and the total is the sum of the page medians.
- Host load average was 16-40 throughout (shared Mac mini). Treat absolute ms as noisy and buffer counts as exact. One run of Q7 chunk 0 took 19.6 s (a host stall); its median is 20 ms.

## Every query on the two tables

| ID | Caller -> statement | Source |
|---|---|---|
| Q1 | upsertEvents: INSERT .. ON CONFLICT (signature, ix_index) DO NOTHING | src/lpVault/store.ts:304-306, called at src/services/LpVaultIndexer.ts:247 |
| Q2 | loadEvents: WHERE network, registry, user_wallet ORDER BY slot, signature, ix_index, `.range()` pages of 1000 (OFFSET) | src/lpVault/store.ts:316-324, via recomputePosition store.ts:107-112 (LpVaultIndexer.ts:261, :473) |
| Q3 | loadPosition: WHERE network, registry, user_wallet (PK) | src/lpVault/store.ts:339-345, via recomputePosition; src/scripts/backfill-lp-vault.ts:68 |
| Q4 | writePosition: upsert ON CONFLICT (network, registry, user_wallet), 1 row | src/lpVault/store.ts:351-353, via recomputePosition; LpVaultIndexer.ts:434 (row-by-row fallback) |
| Q5 | listOpenPositions: WHERE network, registry AND (lp_shares>0 OR onchain_lp_shares>0) ORDER BY user_wallet, OFFSET pages | src/lpVault/store.ts:361-368, LpVaultIndexer.ts:273 (skip path), :450 (reconcileOpenPositions) |
| Q6 | listOpenPositionsMany: registry IN (<=100) + open filter ORDER BY registry, user_wallet, OFFSET pages | src/lpVault/store.ts:384-392, LpVaultIndexer.ts:373 (batched reconcile) |
| Q7 | loadEventsMany: registry IN (..) AND user_wallet IN (..) ORDER BY registry, user_wallet, slot, signature, ix_index, OFFSET pages, chunks of 100 positions | src/lpVault/store.ts:421-432, LpVaultIndexer.ts:374 |
| Q8 | writePositions: 500-row upsert (RECONCILE_WRITE_CHUNK) | src/lpVault/store.ts:456-458, LpVaultIndexer.ts:420 |
| A1 | app queryLpVaultPosition: WHERE network, market_slab, user_wallet LIMIT 1 | percolator-launch app/lib/indexer-db.ts:1007 (fn 994-1012) |
| A2 | app earn route fallback (PostgREST): same predicate, `.limit(1).maybeSingle()` | percolator-launch app/app/api/earn/[slab]/position/[wallet]/route.ts:82-90 (same plan as A1) |

No other src/ file and no SQL function, view or migration reads these tables. `lp_vault_sync_cursor` is out of scope.

## Results, PG16, migrated schema (`out/pg16-base/summary.tsv`, plans in `out/pg16-base/*.r3.txt`)

| ID | Input | Median ms | Buffers (shared) | Plan | Rows read |
|---|---|---|---|---|---|
| Q1 | 3 rows, 1 dup | 0.57 | 62 hit / 2 read | Insert, arbiter pkey | 3 |
| Q2 | median position (2 ev) | 0.18 | 18 | Index Scan idx_lp_vault_events_position -> Incremental Sort | 2 |
| Q2 | p99 position (113 ev) | 1.03 | 132 | same | 113 |
| Q2 | hot position (8,666 ev), 9 pages | **1,447 total** (worst page 268) | **42,822 total** | same; page k reads (k+1)x1000 rows | 43k (vs 8.7k needed) |
| Q3 | one position | 0.12 | 7 | Index Scan pkey | 1 |
| Q4 | 1 row | 0.44 | 28 | Insert ON CONFLICT DO UPDATE | 1 |
| Q5 | median registry (249 open) | 25.8 (scan 1.8) | 415 | Index Scan pkey, Filter open (157 removed) | 406 |
| Q5 | hot registry (21,889 open), 22 pages | **12,603 total** (worst 896) | **398,768 total** | Index Scan pkey + Filter, OFFSET | grows with pages² (33.8k rows needed) |
| Q6 | 60 registries (64,869 open), 65 pages | **49,130 total** (worst 2,623) | **2,096,210 total** + temp | pages 0-49: Index Scan pkey, **Index Cond network only, registry=ANY as Filter**; pages 50-64: **Seq Scan + Sort (external merge, spills to disk)** | ~2.1M |
| Q7 | 6 sampled chunks x 2 pages | mean 18.9 / page (1.5-72.5) | 586-1,612 / page | Index Scan idx_lp_vault_events_position (both IN lists in Index Cond) -> **Sort** (quicksort, ~650 kB in memory) | ~0.6k-1.2k / chunk |
| Q8 | 500 rows | 140 | 7,297 | Insert ON CONFLICT DO UPDATE | 500 |
| A1 | hit / miss | 0.068 / 0.043 | 4 / 3 | Limit -> Index Scan idx_lp_vault_positions_market_user | 1 / 0 |

Notes:
- The Q5 median of 25.8 ms is mostly `json_agg` time under load: the scan finishes at 1.8 ms, and on PG18 the same query took 4.4 ms.
- For Q7, a full batched reconcile (649 chunks) costs about 649 x 2 pages x ~19 ms ≈ 25 s of DB time. That is acceptable, and the per-chunk sort is small and in memory.

### PG18 cross-check (`out/pg18-base/`)

- Q6 keeps `registry = ANY(...)` in the Index Cond. All 65 pages are Index Scans with no Seq Scan or Sort. It still takes 42,300 ms total and **3,369,993 buffers**, because OFFSET re-reads every earlier row.
- Q7 uses an Incremental Sort instead of a full Sort, with 341-1,242 buffers per page.
- Q5 hot takes 7,910 ms total and Q2 hot 1,585 ms total. Point queries are the same as on PG16.
- **Upgrading Postgres removes the seq scan but not the quadratic paging.**

## Fix candidates measured (`bench2.sh`, `out/pg16-fix/summary.tsv`)

Keyset form: page k adds `AND (slot, signature, ix_index) > (<last row>)` (Q2), `AND user_wallet > <last>` (Q5) or `AND (registry, user_wallet) > (<last>)` (Q6), and drops the OFFSET.

| Reader (hot / all) | OFFSET today | Keyset, no new index | OFFSET + P1 | Keyset + P1 | OFFSET + E1 | Keyset + E1 |
|---|---|---|---|---|---|---|
| Q2 loadEvents hot (9 pages) | 1,447 ms / 42,822 buf | **174 ms / 8,437 buf** | n/a | n/a | 1,318 ms / 42,663 buf | 289 ms / 8,306 buf |
| Q5 listOpenPositions hot (22 pages) | 12,603 ms / 398,768 buf | **1,849 ms / 34,928 buf** | 7,168 ms / 256,869 buf | **1,003 ms / 22,293 buf** | n/a | n/a |
| Q6 listOpenPositionsMany (65 pages) | 49,130 ms / 2,096,210 buf | **10,943 ms / 175,388 buf** | 41,237 ms / 2,178,383 buf | **3,862 ms / 66,069 buf** | n/a | n/a |

- **E1** = `(network, registry, user_wallet, slot, signature, ix_index)` on events, 243 MB. It brings no read gain: the existing index plus Incremental Sort already stops at the LIMIT.
- **P1** = partial `(network, registry, user_wallet) WHERE lp_shares > 0 OR onchain_lp_shares > 0` on positions, 8.4 MB. It removes the closed-position rows that the Filter now discards (35 %) and keeps `registry = ANY` in the Index Cond on PG16.
- With the existing index, keyset on Q2 becomes the Index Cond `slot >= <last slot>` plus a 1-row Filter.

## Write cost (`writecost2.sh`, `out/writecost2-pg16.tsv`, raw plans `out/wc2.*.txt`)

Each variant runs a fixed statement in BEGIN/ROLLBACK, 3 interleaved rounds. WAL records are deterministic. WAL bytes include full-page images after each checkpoint or index build, so round 1 is high. Times are noisy at load 16-40, so read them as same-round ratios.

| Statement | Variant | WAL records (r1/r2/r3) | WAL bytes r2/r3 | Shared dirtied r2/r3 | Exec ms r1/r2/r3 |
|---|---|---|---|---|---|
| 30k new events (= 10k upsertEvents calls) | base (pkey + idx_lp_vault_events_position) | 134,425 / 131,526 / 131,791 | 29.0 / 26.4 MB | 33,257 / 33,587 | 13,482 / 26,127 / 7,400 |
| | without idx_lp_vault_events_position | 92,043 / 92,790 / 92,361 | 16.7 / 16.7 MB | 6,280 / 6,798 | 8,235 / 17,855 / 3,992 |
| | base + E1 | 153,215 / 153,063 / 154,027 | 32.3 / 32.4 MB | 53,590 / 55,022 | 82,472 / 11,506 / 12,520 |
| 5k existing positions upserted (= 10 writePositions chunks) | base (pkey + market_user) | 11,280 / 11,386 / 11,298 | 1.50 / 1.48 MB | 5,185 / 4,902 | 1,644 / 706 / 599 |
| | without idx_lp_vault_positions_market_user | 12,678 / 12,051 / 12,619 | 1.45 / 1.53 MB | 29 / 35 | 1,845 / 327 / 420 |

The market_user index is the only path for the app read, so dropping it is not proposed. The dirtied-page gap is recorded for completeness.
| | base + P1 | 26,982 / 27,672 / 26,979 | 3.89 / 3.85 MB | 3,283 / 3,567 | 3,524 / 685 / 1,036 |

What this means per write:
- `idx_lp_vault_events_position` costs about 1.3 WAL records, about 325-410 B WAL and about 0.9 dirtied pages per event. Event inserts run about 1.5-1.9x slower with it (same-round ratios 1.64 / 1.46 / 1.85).
- E1 would add about 0.7 records and about 150-200 B WAL per event, plus 243 MB on disk.
- P1 makes every position upsert that changes `lp_shares` non-HOT, so all three indexes are written: 2.4x the WAL records and 2.6x the WAL bytes. Same-round time ratios are 2.1x / 0.97x / 1.7x.
- At the indexer's real rate (devnet: a handful of LP events per minute; a reconcile writes at most the open positions), P1's extra cost is small in absolute terms (~0.5 KB WAL per position write). It is still the trade-off to weigh against a 49 s -> 3.9 s reconcile read.
- The pgbench single-writer runs (`out/writecost-*.tsv`) swung 60-640 tps with host load and are kept only as raw data.

## Recommendations

1. **(Code, no migration)** Switch the three OFFSET loops in `src/lpVault/store.ts` (316-324, 361-368, 384-392) to keyset paging on their existing ORDER BY keys:
   - loadEvents: `.or()` / row filter on `(slot, signature, ix_index)` after the last row, or filter `slot.gte.<last>` and drop already-seen `(signature, ix_index)` client-side.
   - listOpenPositions: `.gt("user_wallet", last)`.
   - listOpenPositionsMany: `registry > last OR (registry = last AND user_wallet > last)`.
   - loadEventsMany gains little (chunks are about 1 page).
   - Measured gains: 8.3x / 6.8x / 4.5x, and the quadratic buffer growth is gone. This is the fix for "LP history page speed".
2. **(Optional migration, after 1)** Add P1 `CREATE INDEX CONCURRENTLY idx_lp_vault_positions_open ON lp_vault_positions (network, registry, user_wallet) WHERE lp_shares > 0 OR onchain_lp_shares > 0;` only if batched-reconcile DB time matters. Keyset alone gives 10.9 s; keyset + P1 gives 3.9 s. The cost is the 2.4x position-write WAL above.
3. Do not add E1. Keep `idx_lp_vault_events_position` and `idx_lp_vault_positions_market_user`.

## Reproduce

```
./setup.sh ../..                     # PG16 cluster /tmp/idx-lvqp-1213:55671, all migrations
./psqlw -f seed.sql < /dev/null      # ~7 min
./bench.sh out/pg16-base             # ~15 min
./bench2.sh out/pg16-fix base; ./bench2.sh out/pg16-fix E1; ./bench2.sh out/pg16-fix P1
# write cost needs the key table:
./psqlw -c "CREATE TABLE lp_vault_positions_keys AS SELECT (row_number() over (order by registry, user_wallet))::int - 1 AS k, network, registry, user_wallet FROM lp_vault_positions; CREATE UNIQUE INDEX ON lp_vault_positions_keys (k)" < /dev/null
./writecost2.sh out/writecost2-pg16.tsv
# PG18: PGV=18 LVQP_D=/tmp/idx-lvqp-1213-pg18 LVQP_PORT=55672 for setup/psqlw/bench
```
