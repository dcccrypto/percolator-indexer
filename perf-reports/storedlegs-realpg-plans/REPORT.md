# IDX-PERF-REPORT-STOREDLEGSREALPGPLANS — stored-legs and position reads on real Postgres at 5M trades

Job J-20261212-IDX-PERF-REPORT-STOREDLEGSREALPGPLANS, 2026-12-12. Base: feat/v22-indexer d55fbca (all 25 supabase/migrations applied).
Scratch PG16.14 only (local socket and 127.0.0.1, `/tmp/idx-slrp-1212`, port 55721). No hosted DB was touched. No PR (measured report).
Harness: `~/agent-worker/reports/IDX-PERF-REPORT-STOREDLEGSREALPGPLANS/`, also pushed to branch
`agent/J-20261212-IDX-PERF-REPORT-STOREDLEGSREALPGPLANS` under `perf-reports/storedlegs-realpg-plans/`.

## Verdict (outcome first)

1. **Indexes do what the tests claim.** Every stored-legs read uses `uq_trades_sig_asset_leg`. With the repo index set, every position read is an
   **Index Only Scan on `idx_trades_position_lookup_cover`** with 0 heap fetches (at most 1). No read seq-scans.
   Warm p95 is ≤ 7.5 ms for every single statement, and ≤ 22.5 ms for the worst one (whale page 100).
2. **The whole-read check is over 50 ms in one place: `fetchTraderPositionEvidence` on a large position.** It uses OFFSET paging (`.range()`), so each
   page re-walks every earlier index entry. A 100k-fill (trader, slab, asset) takes **1,028–1,059 ms per call** (101 pages, warm).
   **Proposal: keyset paging (`id > last`), as `storedLegs.readAllPages` already does.** Measured result: **110–285 ms per call (p50 255 ms)**, 2.3 ms per page
   vs 10.2 ms, and it stays index-only. It also stops a concurrent insert from shifting rows across a page (a random-uuid `id` lands anywhere
   in the order), which OFFSET does not prevent.
3. **If the hosted DB never ran `db/manual/20261115120000_trades_covering_read_indexes.sql`, position reads are badly slower.** On a populated table the
   stand-in migrations only warn, so the hosted DB may have neither position index. In that state the whale's page 1 takes **121 ms p95** and page 100 takes **598 ms p95**
   (a bitmap AND of idx_trades_slab and idx_trades_trader_created, 78k buffers). The full call would be about 100 × 0.5 s.
   **Proposal: run the db/manual file by hand.** Measured result: 3.1 ms and 22.5 ms p95 (state A below). I could not check the hosted index state (no hosted access in this job), so it goes under Needs Khubair.
4. **Disk-cold `fetchStoredLegsMany` (100 sigs) reached 1.2–1.8 s.** Each signature is a random key in a 632 MB unique index: about 228 index pages per chunk, about 8 ms per page read on this
   host at load average ~30. This only happens when the uq index is not in RAM. **Proposal: keep `uq_trades_sig_asset_leg` resident.** It is also the arbiter for every
   insert. Size: 632 MB per 5M trades, about 126 B per row. With pg_prewarm after restart, the measured shared-buffer reads drop from 228 to 5 per chunk. With the OS cache warm, the chunk read is 2–4 ms p95.

## Seed (seed.sql, 2 min 48 s)

| item | volume |
|---|---|
| markets | 200 (skew floor(200·r^1.5)) |
| traders | 50,001 (50,000 skew floor(50000·r^2), top wallet ~0.45 %; + 1 whale) |
| trades | **5,002,000** over 90 days, inserted in created_at order; 4,348,139 distinct tx_signatures |
| legs/tx | bulk 90 % 1 leg, 10 % 2–3 legs (devnet census as in baseline-hot-queries); + 10 split orders × 1,200 legs, 100 × 30 legs |
| whale | 1 (trader, slab, asset) with 100,000 fills (the 1000x market-maker flow) |
| other | 20 % non-zero asset_index, 1 % liquidation markers (48,850), network devnet |
| sizes | heap 1,447 MB; uq_trades_sig_asset_leg 632 MB; idx_trades_position_lookup_cover 1,328 MB; idx_trades_volume_24h 444 MB; pkey 150 MB; slab/trader_created/network ~330 MB each |

The indexes were dropped for the load and rebuilt from their catalog definitions, which is the state after the `db/manual` CONCURRENTLY build. Then VACUUM ANALYZE ran (relallvisible 185,218 of 185,220).

## SQL measured (exact PostgREST text)

The SQL comes from real PostgREST 16.6 (`prest.conf`, `db-max-rows=1000`), captured with `log_statement=all` (`prest-sql.log`) for the exact supabase-js calls in
`src/db/storedLegs.ts` `readAllPages` (page 1 `Prefer: count=exact`, page n `id=gt.<last>`), in `fetchStoredLegsMany` (`tx_signature=in.(…)`, chunk 100),
and in `src/db/traderNetPosition.ts` `fetchTraderPositionEvidence` (5 eq/neq filters, `order=id.asc`, `offset/limit` 1000). They run as prepared statements (`queries.sql`),
as PostgREST does on pooled connections. Warm runs switch to the generic plan after 5 executions (16 of 20 runs), and the generic plans use the same indexes.

Method (bench.sh):
- **warm**: one session, 1 untimed run, then 20 × `EXPLAIN (ANALYZE, BUFFERS)` on the same input.
- **cold**: 20 rounds. Each round restarts the postmaster (empty 1 GB shared_buffers) and runs each case once on a different input.
- The OS page cache is **not** purged (no sudo). The first cold pass happened to be disk-cold and is reported separately.
- The postmaster runs from `launchctl submit` at default priority, not the agent Background throttle. Host load average during the runs was 24–31.

## Results (state A = repo index set = db/manual applied)

| read (code path) | rows | cold p50 / p95 ms | warm p50 / p95 ms | buffers cold hit/read · warm hit | index (scan type) | index-only? heap fetches |
|---|---|---|---|---|---|---|
| R1p1 fetchStoredLegs page 1 + count, 1-leg tx | 1 | 0.18 / 0.28 | 0.040 / 0.057 | 11/5 · 10 | uq_trades_sig_asset_leg (Index Scan) + sort by id | n/a (heap needed) |
| R1p2 page 2 (`id > last`, empty → end) | 0 | 0.085 / 0.13 | 0.027 / 0.037 | 8/0 · 5 | uq (Index Scan, filter id) | n/a |
| R1Sp1 split order page 1 + count | 1000 of 1200 | 4.8 / 5.4 | 4.1 / 4.5 | 76/68 · 208 | uq (Bitmap; generic: Index Scan) | n/a |
| R1Sp2 split page 2 | 200 | 1.26 / 1.54 | 0.97 / 1.49 | 75/0 · 104 | uq (Bitmap / Index Scan) | n/a |
| R1Sp3 split page 3 (empty) | 0 | 0.64 / 2.17 | 0.30 / 0.53 | 29/10 · 104 | uq ∧ trades_pkey (BitmapAnd) | n/a |
| R2p1 fetchStoredLegsMany 100 newest sigs, page 1 + count | ~113 | 2.05 / 2.84 | 1.42 / 1.86 | 588/228 · 964 | uq (Bitmap, `= ANY`) | n/a |
| R2p2 same chunk page 2 (empty) | 0 | 1.20 / 7.15 | 0.37 / 6.15 | 409/0 · 482 | uq ∧ pkey (custom) / uq (generic) | n/a |
| R2Sp1 chunk = 1 split (1200 legs) + 99 sigs, page 1 | 1000 | 6.1 / 9.1 | 5.4 / 7.4 | 673/168 · 1034 | uq (Bitmap) | n/a |
| R3med position, median tuple | 1 | 0.20 / 0.27 | 0.037 / 0.058 | 3/6 · 6 | idx_trades_position_lookup_cover | **yes, 0** |
| R3hot position, top bulk tuples | 514–1271 | 1.39 / 2.81 | 2.71 / 4.01 | 161/22 · 288 | cover | **yes, 0** |
| R3whale_p1 whale page 1 | 1000 of 100k | 2.57 / 3.60 | 1.60 / 3.11 | 814/37 · 848 | cover | **yes, 0** |
| R3whale_p100 whale page 100 (OFFSET 99000) | 1000 | 38.4 / 42.2 | 19.9 / 22.5 | 83087/3301 · 86385 | cover (walks 100k entries) | **yes, ≤1** |
| **whole whale read, 101 pages (OFFSET, today)** | 100k | — | **1,052 / 1,059** (7 reps, total server ms) | — | cover | yes |

Rows removed by filter: 0 on every position read. The `tx_signature <> excludeSignature` filter is checked from the INCLUDE columns, so no heap visit is needed.
Planning time is ~1.3–2.5 ms cold (catalog load in a fresh backend) and ≤0.2 ms warm.

The disk-cold first pass (single pass, not repeatable without purge; out/A-repo/summary-firstpass-contaminated.md):
- R2p1: **1,214 / 1,836 ms** p50/p95. 228 reads with I/O timing ≈ total, about 8 ms per page.
- R1p1: 9.0 / 47.8 ms (5 reads).
- R2Sp1: 6.3 / 11.6 ms.

## Proposals over 50 ms p95, with measured effect in the scratch DB

| # | read | today | change | measured after | evidence |
|---|---|---|---|---|---|
| P1 | fetchTraderPositionEvidence, whole call, 100k-fill position | 1,028–1,059 ms (10.2 ms/page p50, 19.0 p95) | keyset paging: `select id,…` + `.gt("id", last)` + `.limit(1000)`, end on a short/empty page (same shape as storedLegs q_pn) | **110–285 ms, p50 255 ms** (2.3 ms/page p50, 4.7 p95); 808/808 pages Index Only on cover, heap fetches ≤1 | out/extra/whale-full-{offset,keyset}.txt, whale-full-summary.txt |
| P2 | position reads when db/manual covering file is NOT applied (state B) | whale p1 106.6 / 121.1 ms; p100 482.5 / 598.0 ms; hot 5.5 / 16.4; med 0.09 / 0.12 (bitmap on idx_trades_trader_created [+ idx_trades_slab], 8,926 rows removed on hot) | run `db/manual/20261115120000_trades_covering_read_indexes.sql` (CONCURRENTLY) on the hosted DB | state A: whale p1 1.6 / 3.1; p100 19.9 / 22.5; hot 2.7 / 4.0 ms | out/extra/warm-B_*.txt (DROP INDEX inside BEGIN…ROLLBACK) |
| P3 | fetchStoredLegsMany page 1, uq index not in RAM | 1,214 / 1,836 ms (228 random index-page reads) | keep uq_trades_sig_asset_leg resident: RAM/shared_buffers ≥ ~126 B × trades (632 MB @5M), or pg_prewarm after restarts | with prewarm: 811 hit / **5 read**, 2.9 / 3.9 ms; OS-cached without prewarm 2.0 / 2.8 ms | out/P-prewarm-uq/summary.md |

There is no index change to propose for the stored-legs reads. The plans are minimal: one uq probe per signature, plus a heap visit for the 9 returned columns. A covering
`INCLUDE` for these reads would add another ~1.3 GB index to save ≤5 heap pages per tx, which is not worth it.

## Also seen (no change proposed)

- **Stats misestimate on the whale tuple.** The plan estimates 3,298 rows and the tuple has 100,000. The plan is still the right index, but this would matter if a rewrite added joins.
- **`count=exact` cost.** On page 1 of storedLegs, count=exact re-runs the same uq probe (InitPlan). That is cheap: +0.03 ms warm for 1 sig, about +0.5 ms for 100 sigs.
- **R2p2 / R1Sp3 empty last page.** The custom plan ANDs uq with a `trades_pkey` range bitmap (`id > last`). Generic plans drop the pkey arm. The 6–7 ms p95 outliers are host-load noise (median 0.4–1.2 ms).

## Commands

```
H=~/agent-worker/reports/IDX-PERF-REPORT-STOREDLEGSREALPGPLANS
bash $H/setup.sh <worktree at d55fbca>        # initdb + launchctl-submitted PG16 + stub.sql + 25 migrations (22 s)
$H/psql.sh -f $H/seed.sql                      # 5,002,000 trades (2 min 48 s)
$H/psql.sh -f $H/inputs.sql                    # deterministic inputs (52 s)
$H/bench.sh A-repo                             # warm + 20 cold rounds, all 12 cases (~10 min at load 30)
$H/extra.sh                                    # state B (no cover) + whole whale read OFFSET vs keyset
SKIPWARM=1 PREWARM=uq_trades_sig_asset_leg $H/bench.sh P-prewarm-uq R1p1 R2p1 R2Sp1
python3 -I $H/summarize.py $H/out/<label>      # p50/p95 table
launchctl remove idx-slrp-pg                   # stop the scratch cluster
```

Capturing the SQL: run PostgREST 16.6 with `prest.conf` and set `ALTER ROLE authenticator SET log_statement='all'`. Then curl the same URLs supabase-js builds (see prest-sql.log).

## PROVEN / TESTED / ASSUMED / UNRESOLVED

- PROVEN: these plan shapes, index choice, index-only status and heap fetches on PG16 at 5,002,000 rows for the exact PostgREST SQL.
- TESTED: p50/p95 over 20 runs, cold and warm, per read. The OFFSET vs keyset whole-read times. State B times. The prewarm read counts.
- ASSUMED: the leg distribution is the devnet census (90/10), and the whale is synthetic. The hosted DB is PG15/17 under Supabase PostgREST 12.x: the SQL shape is the same family, but its plans and RAM were not measured.
- UNRESOLVED:
  - whether the hosted DB has idx_trades_position_lookup_cover (P2);
  - a true disk-cold p95 over 20 runs (needs an OS cache purge, sudo);
  - P1 is measured on SQL only; no code change was made, since the goal says no PR.

## Needs Khubair

Has `db/manual/20261115120000_trades_covering_read_indexes.sql` been run on the hosted DB? Options: (a) yes, nothing to do; (b) no: run it by hand (CONCURRENTLY, cuts whale page reads from ~0.1–0.6 s to 3–23 ms); (c) check with `select indexname from pg_indexes where tablename='trades'` first.
