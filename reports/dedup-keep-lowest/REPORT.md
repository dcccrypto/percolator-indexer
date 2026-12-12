# Does 20260903 step 1 ("keep the LOWEST id") keep the worse trade row?

Job J-20261212-IDX-REPORT-DEDUPKEEPLOWESTROWQUALITY, 2026-12-12. Base feat/v22-indexer b9ad44d
(migrations snapshot). Writers read at 5ee8735, the last writer state before the migration
landed in 0cd4daa (#199). The exception is the webhook leg numbering, which is read at 569fa82^
(f60088f..ec91078): 5ee8735 already carries the #197 fix, and the B classes model the pre-fix
numbering that created the duplicates. Scratch PostgreSQL 16.14, own cluster `/tmp/dkl/pg:55621`. No
migration edits, no live DB touched.

## Answer

The premise that step 1 picks between the first and the later row of a bug duplicate is wrong
in two places, and both make history worse than the claim suggests:

1. **Step 1 never touches the #195 bug-1 duplicates.** The webhook renumbering gave the second
   copy a DIFFERENT `leg_index` (0 vs 1). Step 1 partitions by `(tx_signature, asset_index,
   leg_index)`, so the two copies are in different groups. Both survive, including the bad copy
   (stale poll price, price 0, or the stream's x1e6 price). Replay classes B1, B5 and B7 each
   keep 2 fills for 1 real fill, and step 1 deleted 0 of them.
2. **Step 1 can only delete NULL-signature rows.** A unique index on the key has existed since
   the v17 baseline (partial `WHERE tx_signature IS NOT NULL`, then non-partial NULLS DISTINCT in
   20260726181000). So two rows with the same non-NULL key cannot exist. The replay proves this:
   the second insert gets 23505. All three in-window writers always send a non-empty signature
   (webhook regex check, poll signature from `getSignaturesForAddress`, stream signature from the
   Atlas `transactionSubscribe` notification). So no in-window repo writer produced anything step 1 could delete. On those
   NULL rows, "lowest id" is a coin flip, not "first written": `id` is `UUID DEFAULT
   gen_random_uuid()`. Lowest id was the first-written row in 1960 of 4000 pairs (49.0 %). The
   correct row survived about 50 % of the time in every quality class, whichever row was written
   first. Two DIFFERENT NULL-signature fills on different slabs collapse to one row (A5, 1 real
   fill lost).

Where "first writer wins" really happened, it happened at **write time**. The second writer's
`ON CONFLICT DO NOTHING` / swallowed 23505 dropped its row, and step 1 later saw a single row.
In the replay this kept the stream's x1e6 row (C1), a poll price-0 row (C2), and in one
cross-slab layout it deleted a real fill on another slab and doubled a fill (D1).

## Writers in the window (2026-07-26 .. 2026-09-03) and which one writes first

Commits touching the trade insert paths in the window: f60088f, 99dbff0 (batch upsert
`insertTradeRows`), ec91078, 569fa82 (#197 leg fix), 5ee8735, then 0cd4daa (this migration +
`assertHasSignature`).

| writer | key numbering (pre-#197) | price stored | usual order |
|---|---|---|---|
| EventStreamService (Atlas WS, opt-in via HELIUS_ATLAS_WS_URL) | fills = tx-global position 0..n, markers 1000+i | `readMarkPriceE6` **raw e6, not /1e6** (x1e6) until #204 2026-09-28; skips the fill if the read fails | 1st (real time) |
| webhook (`extractTradesFromEnhancedTx`) | markers AND fills renumbered together by array position (`t.leg_index = i`) | post-tx `accountData` mark_ewma/1e6 (correct); **0** if the slab is not in accountData (log strategy neutered) | 2nd (seconds; Helius retries) |
| TradeIndexerPolling (5 min) | marker 1000+i (written before the exists check); batch leg i inside the ix; single fill leg 0 plus `tradeExistsBySignature` skip | CURRENT mark at poll time /1e6 (stale), **0** on read failure | 3rd; first only when webhook delivery failed or was late |

Quality classes the goal names:

| class | could an in-window writer produce it? | who could write it FIRST |
|---|---|---|
| price 0 | yes: poll (slab read fail) and webhook (no accountData) | webhook (normal), poll (webhook late or failed) |
| NULL size on a fill | **no**. Every fill path writes `sizeValue.toString()`. NULL size is for markers only, by design. The size_provenance fallback is 2026-10-12+ | nobody in the window |
| per-lot price | **no**. lot_exp is v2.2 (#277 2026-11-16). The in-window equivalent is the stream's x1e6 unit error | stream (first by design) |
| wrong side | **no**. All three paths derive side from the same `parseTradeSize` i128 sign | nobody in the window |
| stale price | yes: poll | poll only when it beats the webhook |

## Real-PG replay (seeded write sequences, then the migration applied verbatim)

`run.sh` builds the schema from every migration before 20260903, replays each writer's real
write (`wr()` = `INSERT .. ON CONFLICT (key) DO NOTHING`, and poll single-fill does
`tradeExistsBySignature` first), then applies `20260903120000_*.sql` verbatim in one
transaction. Full output: `run-output.txt`. Before: 8030 rows (8002 NULL-sig). Step 1: `DELETE
4001`. After: 4029.

**A: NULL-signature same-key pairs (500 per class; the only rows step 1 deletes)**

| class (worse row first) | survivor first-written | survivor correct | worse row kept |
|---|---|---|---|
| A1 price 0 | 234 | 266 | 234 |
| A2 NULL size | 266 | 234 | 266 |
| A3 x1e6 price | 229 | 271 | 229 |
| A4 wrong side | 239 | 261 | 239 |
| controls (correct row first) A1/A2/A3/A4 | 268/234/247/243 | 268/234/247/243 | 232/266/253/257 |
| A5 two DIFFERENT fills, slabs 1 and 2, NULL sig | | 1 of 2 fills left | 1 real fill deleted |

**B/C/D: real in-window writers (non-NULL sig): step 1 deleted 0 rows in every class**

| class | write sequence | real fills | fills after step 1 | survivors |
|---|---|---|---|---|
| B1 marker+fill tx, poll(batch) first | poll stored x2, webhook marker dropped, webhook fill stored | 1 | **2** | poll leg0 @85.301 WRONG (stale) + webhook leg1 OK |
| B2 poll(single) first | poll marker, poll fill skipped by its own marker (exists check), webhook x2 | 1 | 1 | webhook OK (2 markers) |
| B3 webhook first, poll batch | webhook x2, poll marker stored, poll fill dropped | 1 | 1 | webhook OK (2 markers) |
| B4 webhook first, poll single | webhook x2, poll marker, poll fill skipped | 1 | 1 | webhook OK (2 markers) |
| B5 stream first | stream x2, webhook marker dropped, webhook fill stored | 1 | **2** | stream leg0 @85187279 WRONG (x1e6) + webhook leg1 OK |
| B6 webhook first, stream | webhook x2, stream fill dropped, stream marker stored | 1 | 1 | webhook OK (2 markers) |
| B7 = B1 with poll price 0 | | 1 | **2** | poll leg0 @0 WRONG + webhook leg1 OK |
| C1 single fill, stream first | stream stored, webhook dropped, poll skipped | 1 | 1 | stream @85187279 **WRONG** (x1e6, #204 did not backfill) |
| C2 single fill, poll(0) first | poll stored, webhook dropped | 1 | 1 | poll @0 **WRONG** (repairable by backfill-price-zero-trades) |
| C3 single fill, webhook first | webhook stored, others dropped/skipped | 1 | 1 | webhook OK |
| D1 fills on SLAB1+SLAB2 (asset 0), poll SLAB2 first | poll (SLAB2,leg0); webhook SLAB1 leg0 **dropped**; webhook SLAB2 leg1 stored | 2 | 2 | SLAB2 twice (one stale), **SLAB1 fill lost** |
| D2 same, webhook first | webhook x2, poll skipped | 2 | 2 | both OK |

Markers have no amounts and volume excludes them, but B2/B3/B4/B6 still double the marker rows.

## Read-only operator query (NOT run on any live DB)

`operator_suspects.sql` runs in `BEGIN TRANSACTION READ ONLY ... ROLLBACK` with a 120 s
statement_timeout, and uses only baseline columns. On the scratch DB after all 25 migrations at
b9ad44d (`operator-output-scratch.txt`), every count matches the seeded truth: S1 groups 4 = B1,
B5, B7, D1 (3 with a marker in the tx); S2 price-0 fills 468 = 466 A1 survivors + B7 + C2; S3
x1e6 484 = 482 A3 survivors + B5 + C1; S4 NULL-sig rows 4001, of which 998 have NULL or 0 values. S4 cannot see the x1e6 and wrong-side
NULL-sig survivors. The `before 2026-09-03` / `before 2026-09-29` splits read 0 here only because
the seed timestamps are today. On live, read S1 through its before-#197 subset: two genuine
identical legs of one tx also match S1.

## What is left (no PR, report only)

- Live counts need an operator to run `operator_suspects.sql` (Needs Khubair: read-only query
  on the live DB).
- S1 leftovers need a cleanup that keeps the webhook copy, not the lowest leg or lowest id.
- S3 rows need a /1e6 repair, because #204 fixed only new rows. Limit the repair to stream-era rows
  (before 2026-09-29): pre-#277 per-lot prices can also exceed 1000x the median, and slabs whose
  median is itself x1e6 are missed.
- D-class losses cannot be recovered from the DB. They need a re-index of the affected
  signatures.
- Not modelled: a zero-size batch leg. Poll keeps leg i, which leaves a gap, while webhook
  and stream renumber by position. If the program can emit one, that is another different-key
  duplicate class. Real stream/webhook/poll write order on live was not measured.
- The goal's question was the migration's survivor choice, so these fixes are out of scope here.
