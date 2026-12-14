# IDX-REPORT-UPSERTCONFLICTTARGETSPG — 2026-12-14

Base feat/v22-indexer fa49b0e. PostgreSQL 16.14 (Homebrew), fresh cluster, supabase role stub, all 25 migrations applied in order, one tx each: 25/25 rc 0 (out/apply.tsv).

Verdict: 0 x 42P10 and 0 predicate mismatches. 0 partial unique indexes in public. No PR.

## Upsert sites (git grep onConflict / .upsert( / ignoreDuplicates in src, non-test)

| # | Call site | Table | Conflict cols | Mode | Matching index (PG16 catalog) | PG16 result (row twice) |
|---|---|---|---|---|---|---|
| S1 | src/db/insertTradeRow.ts:216 | trades | tx_signature,asset_index,leg_index | DO NOTHING | uq_trades_sig_asset_leg (non-partial, NULLS NOT DISTINCT) | INSERT 0 1 / 0 0, rows 1 |
| S2 | src/db/insertV22Events.ts:76 | v22_events | signature,ix_index,inner_index,network | DO NOTHING | v22_events_signature_ix_index_inner_index_network_key | 0 1 / 0 0, rows 1 |
| S3 | src/db/tradeCursor.ts:58 | trade_indexer_cursor | network,slab_address | DO UPDATE | trade_indexer_cursor_pkey | 0 1 / 0 1, rows 1, sig updated |
| S4 | src/lib/skippedSignatures.ts:98 | skipped_signatures | signature,source | DO NOTHING | skipped_signatures_signature_source_key | 0 1 / 0 0, rows 1 |
| S5 | src/lpVault/store.ts:306 | lp_vault_events | signature,ix_index | DO NOTHING | lp_vault_events_pkey | 0 1 / 0 0, rows 1 |
| S6 | src/lpVault/store.ts:353 | lp_vault_positions | network,registry,user_wallet | DO UPDATE | lp_vault_positions_pkey | 0 1 / 0 1, rows 1, updated |
| S7 | src/lpVault/store.ts:458 | lp_vault_positions (batch) | network,registry,user_wallet | DO UPDATE | lp_vault_positions_pkey | 0 2 / 0 2, rows 2, updated |
| S8 | src/lpVault/store.ts:482 | lp_vault_sync_cursor | network,registry | DO UPDATE | lp_vault_sync_cursor_pkey | 0 1 / 0 1, rows 1, updated |
| S9 | src/services/StatsCollector.ts:653 | market_stats | slab_address | DO UPDATE | market_stats_slab_address_key | 0 1 / 0 1, rows 1, updated |

src/lpVault/store.ts upsertEvents (LpVaultIndexer.ts:247) is S5. No other .upsert/onConflict outside tests.

## Partial-index check
- Catalog (out/catalog.txt): every matching index has predicate `-`, valid, immediate. Partial unique indexes on the 8 tables: 0; anywhere in public: 0.
- History: v17 baseline created uq_trades_sig_asset_leg `WHERE tx_signature IS NOT NULL`; 20260726181000 rebuilt it non-partial; 20260903120000 rebuilt it NULLS NOT DISTINCT. Later trades index migrations (20261114130000, 20261115120000, 20261120120000 type change) add non-unique indexes only.
- Counterfactual (out/partial.txt, rolled back): S1 SQL against the baseline partial index -> `42P10 there is no unique or exclusion constraint matching the ON CONFLICT specification`; with `WHERE tx_signature IS NOT NULL` inference -> INSERT 0 1. So 181000 is what keeps S1 working; reverting it would break every trade write.

## Controls / edge cases (out/sites.txt)
- C1 trades (tx_signature,leg_index) -> 42P10; C2 v22_events without network -> 42P10 (harness can detect a mismatch).
- N1 leg_index NULL -> 23502 (NOT NULL). N2/N3 NULL tx_signature: second row and a *different* trade dropped silently (NULLS NOT DISTINCT); unreachable because toDbRow calls assertHasSignature (covered by J-20261213-IDX-BUG-NULLSIGDEDUPCOLLIDE). N4 plain INSERT NULL sig twice -> 23505.

## Evidence
PROVEN: 9/9 raw-SQL ON CONFLICT succeed on fresh PG16 chain at fa49b0e; 0 partial unique indexes.
ASSUMED: PostgREST emits ON CONFLICT (cols) with the onConflict list verbatim (shown with real PostgREST 16.6 at 1866358, memory upsert-conflict-targets-sweep; not re-run here).
Rerun: `bash scripts/pg.sh up <wt>; bash scripts/pg.sh psql -f scripts/catalog.sql; ... -f scripts/sites.sql; ... -f scripts/partial.sql; bash scripts/pg.sh down` (~3 s after apply).
