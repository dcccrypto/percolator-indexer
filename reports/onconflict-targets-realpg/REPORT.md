# ON CONFLICT targets vs real Postgres — percolator-indexer feat/v22-indexer 4c17b26

Job J-20261211-IDX-REPORT-ONCONFLICTTARGETSREALPG, 2026-12-11. Report only. No PR was opened because no target is missing.

**Verdict: 9/9 upsert sites have a matching non-partial unique index. There are 0 MISSING targets and 0 cases of 42P10 on a real site.**

Setup:
- PostgreSQL 16.14, fresh cluster.
- Supabase role and default-privilege stub: `scripts/stub.sql`.
- All 25 `supabase/migrations/*.sql` files applied in order, one transaction each. All 25 returned rc 0 (`out/apply.tsv`).

To rerun (about 10 s):
`scripts/pg.sh up <worktree> && scripts/pg.sh psql -f scripts/sites.sql > out/sites.out 2>&1; scripts/pg.sh down`

## Sites

Each site sends the SQL that PostgREST would emit for it, and sends the same row twice:
- For `ignoreDuplicates`: `INSERT … ON CONFLICT (cols) DO NOTHING`.
- For a merge: `… DO UPDATE SET c = EXCLUDED.c`.

| Call site | Table | onConflict cols | Matching unique index | 1st / 2nd insert | Rows after |
|---|---|---|---|---|---|
| src/db/insertTradeRow.ts:216 | trades | tx_signature,asset_index,leg_index | uq_trades_sig_asset_leg (NULLS NOT DISTINCT, non-partial) | INSERT 0 1 / INSERT 0 0 | 1 |
| src/db/insertV22Events.ts:76 | v22_events | signature,ix_index,inner_index,network | v22_events_signature_ix_index_inner_index_network_key | 1 / 0 | 1 |
| src/db/tradeCursor.ts:58 | trade_indexer_cursor | network,slab_address | trade_indexer_cursor_pkey | 1 / 1 (updated) | 1, sig=2nd |
| src/lib/skippedSignatures.ts:98 | skipped_signatures | signature,source | skipped_signatures_signature_source_key | 1 / 0 | 1 |
| src/lpVault/store.ts:306 | lp_vault_events | signature,ix_index | lp_vault_events_pkey | 1 / 0 | 1 |
| src/lpVault/store.ts:353 | lp_vault_positions | network,registry,user_wallet | lp_vault_positions_pkey | 1 / 1 (updated) | 1, shares=2nd |
| src/lpVault/store.ts:458 | lp_vault_positions (batch of 2) | network,registry,user_wallet | lp_vault_positions_pkey | 2 / 2 (updated) | 2, shares=2nd |
| src/lpVault/store.ts:482 | lp_vault_sync_cursor | network,registry | lp_vault_sync_cursor_pkey | 1 / 1 (updated) | 1, sig=2nd |
| src/services/StatsCollector.ts:653 (extra site, not in the goal list) | market_stats | slab_address | market_stats_slab_address_key | 1 / 1 (updated) | 1 |

Negative controls show the harness can detect a missing target:
- trades with `(tx_signature,leg_index)` gives `ERROR: 42P10: there is no unique or exclusion constraint matching the ON CONFLICT specification`.
- v22_events without `network` gives the same 42P10.

## Duplicate-insert cases on trades

| Case | SQL result | Rows |
|---|---|---|
| N1: same trade twice with leg_index NULL, ON CONFLICT DO NOTHING | `ERROR: 23502: null value in column "leg_index" of relation "trades" violates not-null constraint`, on both inserts | 0 |
| N2: same trade twice with tx_signature NULL, ON CONFLICT DO NOTHING | INSERT 0 1, then INSERT 0 0 | 1 (no duplicate) |
| N3: a *different* trade (other slab, trader, side and size) with tx_signature NULL and the same asset/leg | INSERT 0 0, so it is silently dropped | 0 |
| N4: tx_signature NULL twice, plain INSERT (the insertTradeRow.ts:57 path) | 1st ok, 2nd `ERROR: 23505: duplicate key value violates unique constraint "uq_trades_sig_asset_leg"` | 1 |
| C3: counterfactual with a NULLS DISTINCT index (the state as of 20260726181000 only) | INSERT 0 1 twice | 2 (duplicate) |

Correction to the goal text: `uq_trades_sig_asset_leg` is no longer NULLS DISTINCT.
- 20260903120000_trades_dedup_nulls_and_backfill.sql rebuilt it as `NULLS NOT DISTINCT` (catalog: `indnullsnotdistinct = t`).
- The comment in 20260726181000 is stale. It is not wrong for its own point in time.

Is N3 reachable? No. Both trade writers build their rows through `toDbRow` (insertTradeRow.ts:170). `toDbRow` calls `assertHasSignature` (insertTradeRow.ts:91-99), which throws before any DB call if the signature is missing or empty. This matches the earlier finding (memory trades-nullsig-nnd-markers-1aacd84) that 0 src writers send NULL.

leg_index and asset_index are `NOT NULL DEFAULT 0` with number types in TypeScript, so N1 can only happen through a hand-written row.

## Unique indexes per target table (catalog after the full apply)

```
lp_vault_events      lp_vault_events_pkey (signature, ix_index)
lp_vault_positions   lp_vault_positions_pkey (network, registry, user_wallet)
lp_vault_sync_cursor lp_vault_sync_cursor_pkey (network, registry)
market_stats         market_stats_pkey (id); market_stats_slab_address_key (slab_address)
skipped_signatures   skipped_signatures_pkey (id); skipped_signatures_signature_source_key (signature, source)
trade_indexer_cursor trade_indexer_cursor_pkey (network, slab_address)
trades               trades_pkey (id); uq_trades_sig_asset_leg (tx_signature, asset_index, leg_index) NULLS NOT DISTINCT
v22_events           v22_events_pkey (id); v22_events_signature_ix_index_inner_index_network_key (signature, ix_index, inner_index, network)
```

None of these indexes is partial (`indpred` is null everywhere), so PostgREST's column-only `on_conflict` can infer every one of them.

## Limits

- This run uses raw SQL in the form PostgREST emits. It did not go through a live PostgREST.
- The real-PostgREST double-upsert was already done:
  - at 1866358: memory upsert-conflict-targets-sweep, 9/9 match;
  - at 9d8a905: trades-conflict-target-writers, 30 cases.
- `git diff 9d8a905..4c17b26 -- supabase/migrations` is empty.
- Since 1866358, 4 migration files changed (keeper_status column, size_provenance, position lookup index, covering read indexes). None of them contains UNIQUE.
- 0 src files were edited.
