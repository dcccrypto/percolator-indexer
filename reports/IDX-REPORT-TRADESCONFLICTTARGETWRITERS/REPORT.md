# trades writers vs conflict target, real PG16 + PostgREST 16.6 — J-20261209-IDX-REPORT-TRADESCONFLICTTARGETWRITERS

Base: feat/v22-indexer **9d8a905**. Scratch PG 16.14 on 127.0.0.1:55716 (/tmp/tctw), real PostgREST 16.6 on :54916, real postgrest-js 2.100.1,
real `src/db/insertTradeRow.ts`. Only `getSupabase()` is a stand-in. Hosted DB never touched. Report only, no PR.
Rerun: `scripts/run_all.sh <worktree>` (~1 min). Raw output: `out/` (apply, facts, writers-pg16.json/log, table.md).

## Verdict: Done, no PR. 0 writers lose or double a trade.

## 1. Final unique indexes on trades (25/25 migrations applied, 0 failed)

| index | def | NULLS NOT DISTINCT | partial |
|---|---|---|---|
| trades_pkey | UNIQUE (id) | f | no |
| uq_trades_sig_asset_leg | UNIQUE (tx_signature, asset_index, leg_index) | **t** | no |

tx_signature text NULL; asset_index integer NOT NULL DEFAULT 0; leg_index smallint NOT NULL DEFAULT 0. Unchanged since 9ba2f50 (`git diff 9ba2f50 9d8a905 -- supabase/migrations` is empty).

## 2. Every trades writer (rg `.from("trades")`, `onConflict`, SQL `INSERT INTO trades` over src/, scripts/, supabase/)

| # | site | kind | conflict list | matches uq_trades_sig_asset_leg |
|---|---|---|---|---|
| W1 | src/db/insertTradeRow.ts:212-219 `insertTradeRows` | upsert ignoreDuplicates + select | tx_signature,asset_index,leg_index | **yes** |
| W2 | src/db/insertTradeRow.ts:57,59 `insertTradeRow` | plain insert, 23505 swallowed (:61) | none (index raises 23505) | n/a |
| W3 | src/scripts/backfill-price-zero-trades.ts:321-327 | update by id (price 0 guard) | none | n/a (never inserts) |

No SQL function or migration inserts into trades (0903 only deletes). Callers: webhook.ts:570, EventStreamService.ts:436, TradeIndexer.ts:798/808/871/920, v22LogEvents.ts:132 — all via W1/W2. Other `.from("trades")` hits are reads (storedLegs.ts:64, traderNetPosition.ts:85, backfill :207/:347).

## 3. Per writer x case (real call -> real PostgREST -> PG16)

| writer | case | calls | stored | outcome |
|---|---|---|---|---|
| W1 | C1 new row | `[key 0/0]` | 1 | accepted |
| W1 | C2 exact duplicate | `[key]`, `[]` | 1 | accepted |
| W1 | C2b same key, other payload | `[key]`, `[]` | 1 (first price kept) | accepted |
| W1 | C2c dup inside one batch | `[key]` | 1 | accepted |
| W1 | C3 same sig, other leg | `[0/0]`, `[0/1]` | 2 | accepted |
| W1 | C3b same sig, other asset | `[0/0]`, `[1/0]` | 2 | accepted |
| W1 | C3c batch known + new leg | `[0/0]`, `[0/1]` | 2 | accepted |
| W1 | C4 NULL leg_index | throws 23502 | 0 | refused-loud |
| W1 | C4b NULL asset_index | throws 23502 | 0 | refused-loud |
| W1 | C4c leg omitted in a 2-row batch | throws 23502 | 0 | refused-loud |
| W1 | C4d NULL leg + valid row, one batch | throws 23502 | 0 of 1 valid | refused-loud (whole batch; known batch-poison, caller retries/5xx) |
| W1 | C4e NULL tx_signature | throws before DB (GH#195 guard) | 0 | refused-loud |
| W1 | C4f leg omitted, 1-row batch | throws 23502 (array body -> NULL) | 0 | refused-loud |
| W2 | C1 new row | true | 1 | accepted |
| W2 | C2 exact duplicate | true, false | 1 | accepted |
| W2 | C2b same key, other payload | true, false | 1 (first kept) | accepted |
| W2 | C3 same sig, other leg | true, true | 2 | accepted |
| W2 | C3b same sig, other asset | true, true | 2 | accepted |
| W2 | C4 NULL leg_index | throws 23502 | 0 | refused-loud |
| W2 | C4b NULL asset_index | throws 23502 | 0 | refused-loud |
| W2 | C4c leg omitted (object body) | true, false | 1 at leg 0 (DB DEFAULT) | accepted, see note A |
| W2 | C4e NULL tx_signature | throws before DB | 0 | refused-loud |
| W1+W2 | 12 concurrent same key (6+6) | exactly 1 call reports new | 1 | accepted |
| W3 | update price 0->7 twice | 1 row, 0 rows | 1 | accepted (no insert path) |
| W1 / W2 | PGRST204 retry path (size_provenance column hidden): new, dup, other leg | W1 `[0/0]`,`[]`,`[0/1]`; W2 true,false,true | 2 / 2 | accepted |
| control | onConflict leg,asset,sig (reordered) | 1, 0 | 1 | accepted |
| control | tx_signature,leg_index / +network / tx_signature | 42P10 x2 | 0 | **42P10** (harness detects a wrong list) |

0 x 42P10 on real writers, 0 silent duplicate, 0 silent drop. Full call text in `out/table.md`.

## Notes / doubts (not filed)

- A. W2 with the `leg_index` key absent (not null) stores leg 0 via the column DEFAULT, so two such legs of one tx would collapse. Unreachable:
  `IndexerTradeRow.leg_index` is `number` and every producer sets it (TradeIndexer.ts:880/1076/1179/1271, EventStreamService.ts:392/424,
  webhook.ts:885/906, v22LogEvents.ts:56). W1 refuses the same input (23502), so the two writers differ on it. Not a lost trade today.
- B. v22LogEvents.ts:131-136 logs and swallows a failed liquidation-marker write (event row kept in v22_events). That is a marker, not a fill,
  and is outside the conflict-target question; noted only.
- C. The 0903 backfill survivor finding (random uuid, NULL-sig rows collapse) from IDX-REPORT-TRADESCONFLICTTARGETREALPG still applies; not redone.
- Only PG16 run (goal scope). Prior job showed PG15 identical at 9ba2f50, and the migrations are unchanged since.
