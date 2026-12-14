# skipped_signatures: re-index gap (feat/v22-indexer fa49b0e)

Job J-20261213-IDX-REPORT-SKIPPEDSIGREINDEXGAP, 2026-12-14. Local PG16.14 (Homebrew) only, with the full migration
chain applied 25/25 on a Supabase role stub. No src change, no PR (no new trade-loss path; see Verdict).

## Verdict

- **No code ever reads a pending row or sets `reindexed_at`.** This holds in the indexer, launch, keeper, app and meta. A skipped trade stays missing until someone re-indexes it by hand, and no script exists for that.
- **The writer is `ON CONFLICT (signature, source) DO NOTHING`.** A second skip with the same key never overwrites the original error.
  - **Gap G1 (latent, worth fixing):** a re-skip *after* an operator sets `reindexed_at` returns 201 but leaves the row looking re-indexed. It drops out of the pending set, and the new error is lost.
  - **Gap G2 (latent):** if it happens in the same process, the in-memory `seen` Set swallows it entirely: no log, no Sentry, no row.
- **What the trader sees:** the fill is missing from history, stats, volume and leaderboard. Positions and unrealised PnL are unaffected (read from chain). A later tag-44 close can be sized from a net position that is missing the skipped fill.
- **Recommendation:** add a re-index job together with a writer change to `DO UPDATE ... WHERE reindexed_at IS NOT NULL`, plus an alert on the pending count. Details below.

## Q1: readers and writers (grep, read-only)

Evidence: `out/grep-indexer.txt`, `out/grep-clones.txt`.

| Kind | Where |
|---|---|
| Table access in code | `src/lib/skippedSignatures.ts:96` (the single upsert). No other `.from("skipped_signatures")` exists in src/ or scripts/. |
| Writer call sites (15 lines) | TradeIndexer.ts:558, 618, 714, 1062, 1280<br>webhook.ts:443, 958, 1083, 1097, 1113<br>EventStreamService.ts:254, 314, 377, 443<br>LpVaultIndexer.ts:268<br>autoMarketFields.ts:263, 271 |
| Readers of pending rows | **none**. `git grep reindexed_at fa49b0e -- src scripts bench tests` returns 0 lines. `scripts/` has 0 mentions. |
| Setters of `reindexed_at` | **none** (same grep). |
| Migrations | 20261005120000 (create); 20261119120000:52-53 (grants); 20261015120000:2 (comment only) |
| percolator-launch | origin/feat/v22-app 7e1fb411 and origin/main 723683c4: 0 hits |
| percolator-oracle-keeper | HEAD fbf370d and origin/main 3537cf0: 0 hits |
| percolator-app 9f44bf2, percolator-meta 7485f45 | 0 hits |
| percolator-ops 8dafc9a5 | 8 hits, all in ledger docs (e.g. "applied to devnet DB", "mainnet not applied") |

The only "reader" is the partial index `skipped_signatures_pending`. Nothing queries it, but an operator query uses it (EXPLAIN below).

## Q2: PG16 replay of the writer's upsert

The writer is at `skippedSignatures.ts:95-100`: `.upsert(rows, { onConflict: "signature,source", ignoreDuplicates: true })`.

supabase-js 2.100.1 sends `POST /skipped_signatures?on_conflict=signature,source&columns=...` with `Prefer: resolution=ignore-duplicates`. PostgREST turns that into `INSERT ... ON CONFLICT (signature, source) DO NOTHING`.

Two replays were run:
- **Raw SQL** as `service_role`: `scripts/replay.sql`, output in `out/replay-pg16.txt`.
- **The exact supabase-js call** through a real local PostgREST 16.6: `scripts/writer-shape.mjs`, output in `out/writer-shape-pg16.json`.

### Case A: one signature, two sources. Both kept.
```
 id | signature |    source     |              error              | reindexed_at
  1 | SIG_A     | trade-indexer | A1: TradeCpi lot_exp unreadable |
  2 | SIG_A     | v22-events    | A2: v22_events write failed     |
```

### Case B: same (signature, source) after a restart. The original is kept; the new error, slab and network are dropped.
```
INSERT 0 0
 id | signature |    source     | slab  | network |              error               | skipped_at_unchanged
  3 | SIG_B     | trade-indexer | SLAB1 | devnet  | B1: getTransaction returned null | t
```
- The second write had slab SLAB2, network mainnet and error B2, and all of it is gone.
- Through PostgREST: `d2_restart_dup` returned status 201, error null, and the row still holds `D1: original`.
- A duplicate key inside one batch (B2) also keeps the first row with no error, because DO NOTHING tolerates duplicates in the same statement.

### Case C: re-skip after reindex. `reindexed_at` is NOT reset, and the re-skip is invisible in the table.
```
pending before re-skip:  pending_sig_c = 0
INSERT 0 0
 id | signature |       error        |          skipped_at           |      reindexed_at
  7 | SIG_C     | C1: original error | 2026-12-14 00:15:14.147697+00 | 2026-12-14 10:00:00+00
pending after re-skip:   pending_sig_c = 0
```
- PostgREST gives the same result: `e2_reskip` returned 201 with no error, and the row still has `E1: original` and reindexed_at 2026-12-14T10:00:00+00:00.
- Because the write "succeeds", the JSONL fallback and the "table write failed" log never fire.
- **Answer to "does the second write lose the original error?"** No, it keeps the original. What it loses is the *new* error.
- **Answer to "does it reset reindexed_at?"** No. That is the gap: a failed re-index looks done.

G2 (code read, `skippedSignatures.ts:42,64-69`):
- `seen` is a process-lifetime Set, filled *before* the table write.
- So a re-skip in the same process returns at line 70. There is no log, no Sentry event, no counter increment and no write.
- A re-skip after an in-process re-index would be invisible everywhere, not only in the table.
- The same ordering means a transient table failure is never retried in-process. That is the scope of open PR #394, which touches this file; this job made no change there.

### Operator pending query (index works)
```
Limit -> Sort (skipped_at) -> Bitmap Heap Scan on skipped_signatures
         Recheck Cond: (reindexed_at IS NULL) -> Bitmap Index Scan on skipped_signatures_pending
```
`anon`: `permission denied for table skipped_signatures`. `service_role` can UPDATE `reindexed_at` (204 through PostgREST).

## Q3: what a trader sees for a skipped trade

A skipped `trade-indexer` signature means no `trades` row is written for that fill.

| Surface (launch origin/feat/v22-app 7e1fb411) | Source | Effect |
|---|---|---|
| Trade history `api/trader/[wallet]/trades/route.ts:136,151` | `trades` | Fill missing, permanently (no re-index exists) |
| Trader stats `api/trader/[wallet]/stats/route.ts:169,180` | `trades` (side, size, price, fee) | Trade count, volume and fees are under-counted |
| Leaderboard `api/leaderboard/route.ts:94,111` and stats `api/stats/route.ts:394` | `trades` | Volume and trader count are under-counted |
| Open position, size, unrealised PnL, close result | chain portfolio decode (`useClosePosition.ts`, `useLivePortfolioMetrics.ts`) plus browser-local `realized-pnl` | Unaffected; they are not built from `trades` |
| Indexer-side tag-44 close sizing (`traderNetPosition.ts`) | sum of indexed `trades` | See below |
| Earn LP position (`api/earn/[slab]/position/[wallet]`) | `lp_vault_positions` | See below |

Tag-44 close sizing:
- The guard sees a skip only within the same pass (`pass.incomplete`, `earlierIncomplete`).
- `fetchTraderPositionEvidence` never reads `skipped_signatures`.
- So in a **later** poll, a RebalanceReduce close is written with size `min(reduce_q, net)`, where net is missing the skipped fill. The written size can be wrong, and no uncertainty is flagged.
- This is latent: the 9db52dd devnet ix census saw only tag 116 among v2.2 ix events, so no real tag 44 was seen.

Earn LP position:
- A skipped `lp-vault` tx makes the indexer reconcile every open position against on-chain shares (`LpVaultIndexer.ts:268-272`).
- A mismatch sets a sticky `transfer_detected_slot`, so `basis_known=false` (`store.ts:97,157`).
- The user sees shares that are correct but a cost basis and PnL marked unknown, not a wrong number.

## Recommendation

Follow-up fix job: IDX-FIX-SKIPPEDSIG-REINDEX. It should be **one PR that lands after #394**, because both edit `skippedSignatures.ts`.

1. **`scripts/reindex-skipped.ts`**
   - Dry-run by default.
   - Reads pending rows oldest first (uses the partial index).
   - Re-fetches each transaction and runs it through the normal TradeIndexer / LpVault / v22 path, then sets `reindexed_at` only after the write succeeds.
2. **Writer change (fixes G1).** Make the upsert re-open a re-indexed row on a re-skip:
   ```sql
   INSERT ... ON CONFLICT (signature, source) DO UPDATE
     SET error = EXCLUDED.error, skipped_at = now(), reindexed_at = NULL
     WHERE skipped_signatures.reindexed_at IS NOT NULL;
   ```
   - PostgREST cannot express a conditional DO UPDATE. So this needs a small SQL function (RPC) or a separate update when the insert returns 0 rows.
   - Also clear the `seen` entry when re-indexing (fixes G2).
3. **Alert.** `count(*) WHERE reindexed_at IS NULL > 0` for more than one hour, plus the existing `indexer_skipped_signatures_total` log metric. This is the cheap part and can ship on its own.

No PR now. The trade loss itself is the documented design ("recorded, not retried"). G1 only becomes reachable once something sets `reindexed_at`, and nothing does today.

## Reproduce
```
scripts/pg.sh start 16 && scripts/apply.sh 16 ssg <worktree>/supabase/migrations supa
psql -h 127.0.0.1 -p 57716 -U postgres -d ssg -f scripts/replay.sql
scripts/pg.sh prest-start 16 ssg && node scripts/writer-shape.mjs <worktree> http://127.0.0.1:57916 /tmp/ssgap/16/service_role.jwt
```
Requires the PostgREST binary at /tmp/ssr/prest/postgrest/16.6/bin. If it is missing, re-extract it from the Homebrew bottle cache.
