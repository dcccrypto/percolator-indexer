# IDX-PERF-REPORT-SKIPPEDSIGSPENDINGSCAN: skipped_signatures pending scan on real Postgres

Job J-20261211-IDX-PERF-REPORT-SKIPPEDSIGSPENDINGSCAN, 2026-12-11. Report only. No PR and no repo changes.
Base: feat/v22-indexer 4c17b26. The migration and `src/lib/skippedSignatures.ts` are unchanged since 89d7eaa (`git diff 89d7eaa 4c17b26` is empty for both).
Harness, raw JSON and logs: `~/agent-worker/reports/IDX-PERF-REPORT-SKIPPEDSIGSPENDINGSCAN/{scripts,out}/`.

## Verdict

- **The partial index `skipped_signatures_pending` is used** by every reader shape that filters on pending: the oldest-N page, the per-source page, the exists check and the pending count. No query does a seq scan or a Sort at the goal mix (90 % reindexed, 10 % pending). Planning time is under 0.25 ms everywhere.
- **The one slow statement is the pending count** (`select=*` with `count=exact, head`, which is how an alert on a non-zero count would be written). The index finds the rows, but `count(_postgrest_t)` over `SELECT *` needs whole rows, so every pending row is fetched from the heap. At 1M rows (100k pending) this takes **p50 720 ms / p95 898 ms** and reads about 37k heap buffers per call (the whole 323 MB heap, since pending rows are spread across every page).
- **Smallest fix: a query change, no index change.** Either:
  - `select("skipped_at", {count:"exact", head:true})` gives an Index Only Scan on the existing partial index: 1M p50 **48.6 ms** (−93 %), p95 64 ms, 280 buffers, 0 reads. Measured on the scratch DB only.
  - For a pure "non-zero?" alert, `.select("skipped_at").is("reindexed_at", null).limit(1)` takes **0.05 ms** p50 at every size, including 1M rows with 100 % pending.
- **Write path is cheap.** The writer upsert (`ON CONFLICT (signature, source) DO NOTHING`) costs p50 0.53 ms for 10 new rows at 1M. The no-UNIQUE control costs 0.26 ms, so the UNIQUE index adds **about 0.27 ms per 10 rows (about 27 µs/row)**. A batch of 10 duplicates costs 0.42 ms. The real price of the UNIQUE index is space: **173 MB at 1M rows, 54 % of the heap** (88-char base58 key). The partial index is 2.3 MB.
- **Context that matters more than the numbers:** the repo has **no reindex reader** and **nothing sets `reindexed_at`**. There are 0 readers of `skipped_signatures` in `src` at 4c17b26, and the only statement against the table is the upsert at `src/lib/skippedSignatures.ts:95-100`. In production every row stays pending forever, so the realistic steady state is 100 % pending, not 10 %. At 1M rows with 100 % pending:
  - The oldest-N page and the exists check still use the partial index (0.8 ms and 0.05 ms).
  - The `select=*` count becomes a parallel Seq Scan: p50 645–723 ms, p95 979–1211 ms.
  - `select=skipped_at` stays on an Index Only Scan, but only after a plain VACUUM has set the visibility map: p50 284 ms / p95 510 ms. Right after the VACUUM FULL it was a Seq Scan at 390 ms.
  - `limit(1)` is the only form that stays flat in this case.

## Setup

- **Postgres:** PostgreSQL 16.14 (Homebrew), scratch cluster `/tmp/sps/16` on 127.0.0.1:59616, db `sps`. Default config: shared_buffers 128MB, work_mem 4MB, random_page_cost 4, jit on.
- **Host:** Mac16,11, 64 GB, load average about 19–22 for the whole run (other agent jobs). Single-shot timings in the text plans have outliers (for example R4 at 103 ms or 116 ms once). Use the 20-run p50/p95.
- **Migrations:** Supabase role stub plus all 25 `supabase/migrations/*.sql` files in order: `applied ok=25 failed=0` (`out/apply-pg16.txt`).
- **Capturing the SQL (read-only, from the client):** real `@supabase/postgrest-js` 2.100.1 (the lockfile version) drove real PostgREST 16.6 with `log_statement=all` set on `authenticator` (`scripts/capture.mjs`). The SQL text is in `out/captured-sql.txt` (JWTs redacted).
  - W is the writer call copied verbatim from `skippedSignatures.ts:95-100`.
  - R1–R4 are candidate reader shapes, because no reader exists in the repo.
  - The bench runs that exact SQL as a `PREPARE`d statement under `SET ROLE service_role`, which is what PostgREST does. First and last plans were identical for every query, so the generic-plan switch after 5 executions did not change any plan.
- **Data (`scripts/load.sql`, deterministic):**
  - signature: 88-char base58-alphabet, unique.
  - source mix: trade-indexer 60 %, v22-events 20 %, lp-vault 15 %, creator-lookup 5 %.
  - slab: 71 distinct values. network: devnet.
  - error: 6 real-shaped messages of 40–300 chars.
  - skipped_at: spread over 90 days, with id order matching time order.
  - pending: 10 % uniform; the other rows have reindexed_at = skipped_at + 0..3599 s. Followed by `VACUUM ANALYZE`.
- **Measurement:** each query ran 20× with `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`. Writes ran inside `BEGIN … ROLLBACK` so the table stays the same across iterations. Times are server execution time; planning time is listed separately.

| size | rows | pending | heap | pkey | UNIQUE(signature,source) | partial pending idx | load |
|---|---|---|---|---|---|---|---|
| 10k | 10,000 | 1,013 | 3.2 MB | 0.25 MB | 1.8 MB | 0.04 MB | 1.9 s |
| 100k | 100,000 | 10,077 | 32.4 MB | 2.3 MB | 17.3 MB | 0.25 MB | 12 s |
| 1M | 1,000,000 | 100,454 | 323 MB | 22.5 MB | 173 MB | 2.3 MB | 99 s |
| 1M, 100 % pending | 1,000,000 | 1,000,000 | 316 MB | 22.5 MB | 134 MB (after VACUUM FULL) | 22.5 MB | – |

## Statements (exact PostgREST SQL, abbreviated; full text in `out/captured-sql.txt`)

All reads have the form `WITH pgrst_source AS (<core>) SELECT … count(_postgrest_t) … json_agg(_postgrest_t) …`.

| id | postgrest-js call | SQL core |
|---|---|---|
| W | `.upsert(rows,{onConflict:"signature,source",ignoreDuplicates:true})` (writer, `skippedSignatures.ts:95`) | `INSERT INTO skipped_signatures(error,network,signature,slab,source) SELECT … FROM json_to_recordset($1) … ON CONFLICT("signature","source") DO NOTHING RETURNING 1` |
| R1 | `.select("*").is("reindexed_at",null).order("skipped_at").limit(100)` | `SELECT * … WHERE reindexed_at IS NULL ORDER BY skipped_at ASC LIMIT $1 OFFSET $2` |
| R2 | `.select("*",{count:"exact",head:true}).is("reindexed_at",null)` | `SELECT * … WHERE reindexed_at IS NULL` → `count(_postgrest_t)` |
| R2b (proposed) | `.select("skipped_at",{count:"exact",head:true}).is("reindexed_at",null)` | `SELECT skipped_at … WHERE reindexed_at IS NULL` → `count(_postgrest_t)` |
| R5 (proposed, alert) | R1 with `.limit(1)` | same as R1, `LIMIT 1` |
| R3 / R3b | R1 + `.eq("source",…).eq("network","devnet")` (trade-indexer 60 % / creator-lookup 5 %) | `… AND source=$1 AND network=$2 ORDER BY skipped_at LIMIT $3 OFFSET $4` |
| R4 | `.update({reindexed_at}).eq("signature",s).eq("source",src)` | `UPDATE … SET reindexed_at=… FROM json_to_record($1) WHERE signature=$2 AND source=$3` |
| W10_new_noUQ_ctl | control only | W's INSERT on `ss_nouq` (same rows, pkey + partial index, **no** UNIQUE, so no ON CONFLICT) |

## p50 / p95 (ms, EXPLAIN ANALYZE execution time, 20 runs each)

Buffers = shared hit/read for the last run. "pend idx" = the plan uses `skipped_signatures_pending`.

| run | rows | pending | query | p50 | p95 | plan p50 | access path | pend idx | buffers hit/read |
|---|---|---|---|---|---|---|---|---|---|
| base | 10,000 | 1,013 | R1_oldest100 | 0.464 | 0.947 | 0.020 | Index Scan skipped_signatures_pending | yes | 42/0 |
| base | 10,000 | 1,013 | R2_count_pending | 0.988 | 2.136 | 0.005 | Index Scan skipped_signatures_pending | yes | 383/0 |
| base | 10,000 | 1,013 | R2b_count_skipped_at_only | 0.234 | 0.623 | 0.004 | Index Only Scan skipped_signatures_pending | yes | 5/0 |
| base | 10,000 | 1,013 | R5_exists_limit1 | 0.057 | 0.148 | 0.174 | Index Scan skipped_signatures_pending | yes | 3/0 |
| base | 10,000 | 1,013 | R3_src_net_100 | 0.398 | 0.907 | 0.011 | Index Scan skipped_signatures_pending | yes | 69/0 |
| base | 10,000 | 1,013 | R3b_rare_src_100 | 0.881 | 1.477 | 0.024 | Index Scan skipped_signatures_pending | yes | 383/0 |
| base | 10,000 | 1,013 | R4_mark_reindexed | 0.134 | 0.294 | 0.019 | Index Scan skipped_signatures_signature_source_key | no | 15/0 |
| base | 10,000 | 1,013 | W1_new | 0.151 | 0.435 | 0.021 | Insert, arbiter UNIQUE | no | 16/0 |
| base | 10,000 | 1,013 | W10_new | 0.305 | 0.460 | 0.028 | Insert, arbiter UNIQUE | no | 132/0 |
| base | 10,000 | 1,013 | W10_dup | 0.188 | 0.280 | 0.020 | Insert, arbiter UNIQUE (all conflict) | no | 50/0 |
| base | 10,000 | 1,013 | W10_new_noUQ_ctl | 0.139 | 0.234 | 0.010 | Insert, no UNIQUE | no | 60/0 |
| base | 100,000 | 10,077 | R1_oldest100 | 0.894 | 1.051 | 0.241 | Index Scan skipped_signatures_pending | yes | 42/0 |
| base | 100,000 | 10,077 | R2_count_pending | 27.979 | 35.810 | 0.006 | Index Scan skipped_signatures_pending | yes | 3767/0 |
| base | 100,000 | 10,077 | R2b_count_skipped_at_only | 10.610 | 26.046 | 0.007 | Index Only Scan skipped_signatures_pending | yes | 30/0 |
| base | 100,000 | 10,077 | R5_exists_limit1 | 0.053 | 0.153 | 0.142 | Index Scan skipped_signatures_pending | yes | 3/0 |
| base | 100,000 | 10,077 | R3_src_net_100 | 0.398 | 0.629 | 0.129 | Index Scan skipped_signatures_pending | yes | 69/0 |
| base | 100,000 | 10,077 | R3b_rare_src_100 | 2.835 | 7.918 | 0.035 | Index Scan skipped_signatures_pending | yes | 643/0 |
| base | 100,000 | 10,077 | R4_mark_reindexed | 0.111 | 0.513 | 0.018 | Index Scan skipped_signatures_signature_source_key | no | 15/0 |
| base | 100,000 | 10,077 | W1_new | 0.067 | 0.319 | 0.005 | Insert, arbiter UNIQUE | no | 16/0 |
| base | 100,000 | 10,077 | W10_new | 0.318 | 0.478 | 0.030 | Insert, arbiter UNIQUE | no | 160/0 |
| base | 100,000 | 10,077 | W10_dup | 0.209 | 0.343 | 0.019 | Insert, arbiter UNIQUE (all conflict) | no | 50/0 |
| base | 100,000 | 10,077 | W10_new_noUQ_ctl | 0.176 | 0.202 | 0.019 | Insert, no UNIQUE | no | 90/0 |
| base | 1,000,000 | 100,454 | R1_oldest100 | 0.354 | 0.558 | 0.075 | Index Scan skipped_signatures_pending | yes | 42/0 |
| base | 1,000,000 | 100,454 | **R2_count_pending** | **719.501** | **897.659** | 0.005 | Index Scan skipped_signatures_pending (heap-bound) | yes | 629/36975 |
| base | 1,000,000 | 100,454 | **R2b_count_skipped_at_only** | **48.630** | **64.206** | 0.005 | Index Only Scan skipped_signatures_pending | yes | 280/0 |
| base | 1,000,000 | 100,454 | R5_exists_limit1 | 0.050 | 0.119 | 0.154 | Index Scan skipped_signatures_pending | yes | 3/0 |
| base | 1,000,000 | 100,454 | R3_src_net_100 | 0.524 | 1.179 | 0.236 | Index Scan skipped_signatures_pending | yes | 69/0 |
| base | 1,000,000 | 100,454 | R3b_rare_src_100 | 1.481 | 7.177 | 0.168 | Index Scan skipped_signatures_pending | yes | 643/0 |
| base | 1,000,000 | 100,454 | R4_mark_reindexed | 0.178 | 0.355 | 0.021 | Index Scan skipped_signatures_signature_source_key | no | 14/4 |
| base | 1,000,000 | 100,454 | W1_new | 0.153 | 0.247 | 0.012 | Insert, arbiter UNIQUE | no | 16/1 |
| base | 1,000,000 | 100,454 | W10_new | 0.533 | 1.220 | 0.019 | Insert, arbiter UNIQUE | no | 154/16 |
| base | 1,000,000 | 100,454 | W10_dup | 0.417 | 0.543 | 0.029 | Insert, arbiter UNIQUE (all conflict) | no | 40/20 |
| base | 1,000,000 | 100,454 | W10_new_noUQ_ctl | 0.261 | 0.479 | 0.025 | Insert, no UNIQUE | no | 70/10 |
| pend100 (after VACUUM FULL) | 1,000,000 | 1,000,000 | R1_oldest100 | 0.791 | 1.484 | 0.204 | Index Scan skipped_signatures_pending | yes | 22/0 |
| pend100 (after VACUUM FULL) | 1,000,000 | 1,000,000 | R2_count_pending | 644.758 | 978.659 | 0.006 | Parallel Seq Scan | no | 2214/36398 |
| pend100 (after VACUUM FULL) | 1,000,000 | 1,000,000 | R2b_count_skipped_at_only | 389.533 | 440.551 | 0.005 | Parallel Seq Scan (VM not set) | no | 4134/34478 |
| pend100 (after VACUUM FULL) | 1,000,000 | 1,000,000 | R3_src_net_100 | 0.592 | 1.079 | 0.207 | Index Scan skipped_signatures_pending | yes | 40/0 |
| pend100 (after VACUUM FULL) | 1,000,000 | 1,000,000 | R3b_rare_src_100 | 0.736 | 1.981 | 0.150 | Index Scan skipped_signatures_pending | yes | 391/0 |
| pend100 + VACUUM | 1,000,000 | 1,000,000 | R2_count_pending | 723.480 | 1210.928 | 0.006 | Parallel Seq Scan | no | 6310/32302 |
| pend100 + VACUUM | 1,000,000 | 1,000,000 | R2b_count_skipped_at_only | 284.165 | 510.276 | 0.005 | Parallel Index Only Scan skipped_signatures_pending | yes | 34288/0 |
| pend100 + VACUUM | 1,000,000 | 1,000,000 | R5_exists_limit1 | 0.045 | 0.088 | 0.138 | Index Scan skipped_signatures_pending | yes | 4/0 |

No plan had a Sort node. R1, R3 and R5 read the partial index in `skipped_at` order and stop at the LIMIT. In R3b, the source/network filter drops 1,564 rows at 100k/1M (Rows Removed by Filter) before it finds 100 creator-lookup rows, which costs about 1.5–2.8 ms at p50. That is not worth a `(source, skipped_at)` index.

## EXPLAIN plans (1M, 10 % pending; text, single run)

Full text for all three sizes: `out/textplans-{10000,100000,1000000}.txt`. Excerpts at 1M:

```
=== R1 oldest 100 pending
 Limit -> Index Scan using skipped_signatures_pending on skipped_signatures (cost=0.29..6608.83 rows=100903 width=285) (actual time=0.016..0.168 rows=100 loops=1)
   Buffers: shared hit=42                                                        Execution Time: 1.102 ms
=== R2 count=exact head, select=*
 Aggregate -> Index Scan using skipped_signatures_pending on skipped_signatures (cost=0.29..6608.83 rows=100903 width=285) (actual time=0.010..240.628 rows=100454 loops=1)
   Buffers: shared hit=2016 read=35809 dirtied=103 written=496                  Execution Time: 290.714 ms
=== R2b count=exact head, select=skipped_at (proposed)
 Aggregate -> Index Only Scan using skipped_signatures_pending on skipped_signatures (cost=0.29..2625.83 rows=100903 width=8) (actual time=0.229..12.465 rows=100454 loops=1)
   Buffers: shared hit=494 read=13                                               Execution Time: 28.910 ms
=== R3b oldest 100 pending, source=creator-lookup
 Limit -> Index Scan using skipped_signatures_pending (rows=4998 est) (actual rows=100) Filter: source/network   Buffers: shared hit=643   Execution Time: 2.031 ms
=== R4 mark one reindexed
 Update -> Nested Loop -> Index Scan using skipped_signatures_signature_source_key (actual rows=1)  Buffers: shared hit=15 read=3 dirtied=2
=== W upsert 10 new / 10 dup
 Insert on skipped_signatures  Conflict Resolution: NOTHING  Conflict Arbiter Indexes: skipped_signatures_signature_source_key
   new: Buffers shared hit=150 read=5 dirtied=2     dup: Buffers shared hit=42 read=18   Execution Time: 0.179 ms (dup)
```

Single-run R2 was 291 ms here and 720 ms p50 over 20 runs. With shared_buffers at 128 MB and a 323 MB heap, R2 evicts its own pages, so each run re-reads the heap from the OS cache. The 20-run figure is the one to plan with.

## Write cost of the upsert with UNIQUE (signature, source)

| rows | W10_new p50 / p95 | no-UNIQUE control p50 / p95 | UNIQUE overhead (p50) | W10_dup p50 | W1_new p50 |
|---|---|---|---|---|---|
| 10k | 0.305 / 0.460 | 0.139 / 0.234 | +0.17 ms / 10 rows | 0.188 | 0.151 |
| 100k | 0.318 / 0.478 | 0.176 / 0.202 | +0.14 ms / 10 rows | 0.209 | 0.067 |
| 1M | 0.533 / 1.220 | 0.261 / 0.479 | +0.27 ms / 10 rows | 0.417 | 0.153 |

The UNIQUE index costs roughly 15–27 µs per inserted row, growing with the index depth and with how much of the index fits in cache: at 1M the 173 MB UNIQUE index no longer fits in shared_buffers, and the 10-row batch reads 16 pages. A duplicate batch is only an arbiter probe and no heap write (0.19–0.42 ms per 10). The UNIQUE index is also the only index that grows with total rows rather than with pending rows: 173 MB versus 2.3 MB for the partial index at 1M. The skip writer fires only on unreadable transactions, so write latency is not a concern at any measured size. Whether the key is correct is out of scope here (IDX-REPORT-SKIPPEDSIGSKEYREALPG).

R4 (marking a row reindexed) changes `reindexed_at`, a column in the partial index predicate, so the update is never HOT. It writes a new heap tuple and new pkey and UNIQUE entries. It still costs only 0.11–0.18 ms p50.

## Proposed change (measured on scratch only, not in the repo)

There is no seq scan or uncovered sort at the goal mix, so **no index change is proposed**. The one change worth making belongs in whatever reader or alert gets written later (IDX-FIX-SKIPPEDSIG-REINDEX). Never count pending rows with `select=*`:

| statement | 1M / 10 % pending p50 / p95 | 1M / 100 % pending p50 / p95 | change |
|---|---|---|---|
| R2 `select("*",{count:"exact",head:true})` | 719.5 / 897.7 ms (Index Scan + 37k heap reads) | 723.5 / 1210.9 ms (Seq Scan) | – |
| R2b `select("skipped_at",{count:"exact",head:true})` | **48.6 / 64.2 ms** (Index Only Scan, 0 reads) | **284.2 / 510.3 ms** (Index Only Scan) | −93 % / −61 % at p50 |
| R5 `select("skipped_at").limit(1)` (alert on non-zero) | **0.050 / 0.119 ms** | **0.045 / 0.088 ms** | flat in size and mix |

Caveat for R2b: the Index Only Scan depends on the visibility map. Right after `VACUUM FULL`, before a plain VACUUM, the planner chose a Seq Scan (390 ms p50). Autovacuum sets the map in normal operation.

## Not covered / doubts

- There is no real reader to capture. R1–R5 are the minimal shapes a reindex job or alert would use. W is the only statement the indexer actually issues today.
- The host was loaded the whole time (load average about 20). Absolute timings are pessimistic and p95 is noisy; the plan shapes and buffer counts do not depend on load.
- Only PG16 was measured. Supabase hosted PG15/17 should pick the same plans for these predicates.
- Concurrency was not measured: there are no parallel writers or overlapping batches (the 40P01 deadlock was covered in IDX-REPORT-SKIPPEDSIGSMIGREALPG).
