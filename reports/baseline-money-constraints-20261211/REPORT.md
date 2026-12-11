# Money columns vs bad rows on the final schema (IDX-REPORT-BASELINEMONEYCONSTRAINTS)

Job J-20261211-IDX-REPORT-BASELINEMONEYCONSTRAINTS, 2026-12-11. Base `origin/feat/v22-indexer` = 4c17b26. Report only: no migration, no PR.

## Verdict

- On PostgreSQL 16.14 (temp initdb, socket only), the 25 migrations applied 25 of 25, with the Supabase stub.
- Of 75 bad-row probes, the database **refuses 14 and stores 61**.
- Only one stored case is reachable from today's writers: **price 0 on a fill** (T02). The decoders and writers guard everything else, but the database does not, so that defence lives in one place only.
- **NaN gap in the existing CHECKs.** PostgreSQL sorts `NaN` above every number. That means `CHECK (collateral_atoms >= 0)` lets `'NaN'` in (E06 and E07 were stored). Any `>= 0` or `> 0` CHECK added later needs an extra `<> 'NaN'` (or `< 'Infinity'`) term.
- **Why a stored NaN size would matter.** `SUM(ABS(size))` returns NaN. StatsCollector.ts:624 then skips that market's volume on every cycle while the row is inside the 24 h window.

## 1. Money columns in the final schema

Source: `out/columns.tsv` and `out/constraints.tsv`, taken from information_schema and pg_constraint after all migrations.

| table.column | type | null | default | CHECK today |
|---|---|---|---|---|
| trades.size | numeric (unbounded) | YES | – | none |
| trades.price | numeric | YES | – | none |
| trades.fee | numeric | YES | 0 | none |
| trades.side | text | YES | – | `side IS NULL OR side IN ('long','short')` |
| trades.asset_index | integer (20261120120000) | NO | 0 | none (needs 0..65535) |
| trades.leg_index | smallint | NO | 0 | none |
| trades.price_lot_exp | smallint (20261120210000) | YES | – | none (writer cap 0..15) |
| trades.size_provenance | text | YES | – | enum of 3 |
| trades.is_liquidation | boolean | NO | false | none |
| trades.network | text | NO | 'devnet' | devnet/mainnet |
| market_stats.volume_24h | numeric | YES | 0 | none |
| market_stats.volume_24h_usd | numeric | YES | – | none |
| market_stats.trade_count_24h | integer | YES | 0 | none |
| market_stats.last_price | numeric | YES | – | none |
| lp_vault_events.collateral_atoms | numeric(40,0) | NO | 0 | `>= 0` (admits NaN) |
| lp_vault_events.lp_amount | numeric(40,0) | YES | – | `IS NULL OR >= 0` (admits NaN) |
| lp_vault_events.domain | smallint | YES | – | none (decoder reads a u16) |
| lp_vault_positions.lp_shares, pending_redeem_shares, cost_basis_atoms, total_deposited_atoms, total_redeemed_atoms | numeric(40,0) | NO | 0 | none |
| lp_vault_positions.realized_pnl_atoms | numeric(40,0) | NO | 0 | none (sign is legit) |
| lp_vault_positions.onchain_lp_shares | numeric(40,0) | YES | – | none |
| lp_vault_positions.network | text | NO | – | none (trades and markets have one) |
| v22_events.amount (context) | numeric | YES | – | none; network has no CHECK |

## 2. Bad-row results

Full list: `out/probe.tsv`. Each probe ran as `postgres` in its own subtransaction and was rolled back after read-back.

| # | bad row | DB | reachable from indexer writers? (base 4c17b26) |
|---|---|---|---|
| T01 | trades.price -1 | STORED | No. The CPI price is a u64 and must be non-zero (matcherFill.ts:137,147,165, 372). The fallback mark is guarded `> 0` (webhook.ts:1268,1272; markPrice.ts:39,116). |
| **T02** | **trades.price 0 on a fill** | **STORED** | **YES.** In webhook.ts:1262-1275, `extractPrice` falls back to `extractPriceFromLogs`, which returns 0. That 0 becomes `price` at webhook.ts:1133 (TradeNoCpi, tag 44 at :967). The poll path does the same: TradeIndexer.ts:977-986 gets 0 from readMarkPriceFromSlab (:1340, :1364, :1371, :1374) and writes it at :1065 and :1165. This happens when there is no slab post-state, the RPC read fails or the account is a v17/V0 layout. Known class: src/scripts/backfill-price-zero-trades.ts. |
| T03 | price NULL on a fill | STORED | No. Every fill gets a number from `perTokenPrice` of a bigint (lotScale.ts:28-31), which is never NaN. A JS NaN would serialise to JSON null; this was checked. |
| T04, T05 | price 'NaN' / 'Infinity' | STORED | No. JSON cannot carry NaN or Infinity (`JSON.stringify` gives null). |
| T06 | price 1e7 per token (above the sane cap) | STORED | Fallback path: no, it is capped below 1e12 e6. CPI path: only if the wrapper books such an oracle price. There is no upper cap there (matcherFill.ts:372 checks only `=== 0n`), but the value is authored by the wrapper, not produced by a decoder bug. |
| T07 | size 0 | STORED | No: percolatorTxParser.ts:199,232; matcherFill.ts:390 (zero fill skipped); :275,296 (reduce). |
| T08 | size negative | STORED | No. `parseTradeSize` returns a magnitude plus a side (shared dist/utils/binary.js:45-55), and the CPI and ESS paths use `abs()` (matcherFill.ts:395,405). |
| T09 | size 2^63 | STORED | Legit (i128 sizes). It is stored exactly. Precision loss happens only in JS readers (see bigint->Number memory). |
| T10 | size 2^127 | STORED | No. The only source is i128::MIN, and it is skipped by `> I128_MAX` at webhook.ts:1056 and TradeIndexer.ts:1133,1255. |
| T11 | size 2^200 | STORED | No. The decoder reads 16 bytes. |
| T12, T13 | size 1.5 / 'NaN' | STORED | No. `size` is always `bigint.toString()` (webhook.ts:966,1141; TradeIndexer.ts:1071,1168; EventStreamService.ts:386). |
| T14 | size NULL on a fill | STORED | No. Only markers send NULL (webhook.ts:879-882; TradeIndexer.ts:874-877; v22LogEvents.ts:46-49). |
| T15, T16, T17 | fee -1 / 'NaN' / NULL | STORED | No. `computeFeeUsd` returns 0 unless the price is finite and > 0, feeBps > 0 and size > 0 (percolatorTxParser.ts:175-179). Markers send 0. |
| T18 | side NULL on a fill | STORED | No. The type is `"long"\|"short"`, and only markers are null. No CHECK ties side to is_liquidation. |
| T19 | side 'buy' | REFUSED 23514 | – |
| T20, T21 | asset_index 65536 / -1 | STORED | No. u16 reads (percolatorTxParser.ts:196,228; matcherFill.ts:137,147). |
| T22 | asset_index 2^31 | REFUSED 22003 | – |
| T23 | asset_index NULL | REFUSED 23502 | – |
| T24 | leg_index -1 | STORED | No. Counters start at 0, and markers use 1000+. |
| T25 | leg_index 32768 | REFUSED 22003 | Note: v22LogEvents.ts:56 computes `1000 + ix_index*100 + ord`, which overflows once ix_index ≥ 318. That is unreachable, because a 1232-byte tx cannot hold 318 instructions. |
| T26, T27 | price_lot_exp 16 / -1 | STORED | No. `priceLotExpOf` maps anything outside 0..15 to NULL (insertTradeRow.ts:162-168). No caller passes it explicitly. |
| T28 | price_lot_exp 32768 | REFUSED 22003 | – |
| T29 | price_lot_exp NULL on a priced fill | STORED | Only through the missing-column fallback (insertTradeRow.ts:173), which does not apply on the final schema. |
| T30, T31 | marker with lot_exp / size / side | STORED | No. Markers are built all-null (see T14). |
| T32, T33 | bad size_provenance / network | REFUSED 23514 | – |
| T34 | tx_signature NULL | STORED | No. The writer throws (insertTradeRow.ts:91-98,171). |
| S01–S08 | market_stats volume -1 / NaN / 2^200, usd -1, count -1, last_price -1 / 0 / Infinity | all STORED | No. The only indexer writer is the volume upsert at StatsCollector.ts:652. It skips NaN, negative and Infinity (:624) and clamps count (:642). last_price and volume_24h_usd are never written by the indexer. Volume above 2^53 is #423's scope. |
| E01, E02 | lp collateral / lp_amount -1 | REFUSED 23514 | – |
| E03 | collateral u128 max | STORED | Legit (exact). |
| E04, E08 | 10^40 / 'Infinity' | REFUSED 22003 | – |
| E05 | collateral 1.5 | STORED **as 2** (silent rounding by the scale-0 typmod) | No. The value is a bigint string (store.ts:298-299). A CHECK cannot catch this, because the cast happens before the CHECK runs. |
| **E06, E07** | **collateral / lp_amount 'NaN'** | **STORED despite the `>= 0` CHECK** | No (bigint strings). This is a hole in the existing CHECK, not a live bug. |
| E09 | domain 32768 | REFUSED 22003 | Not reachable while slots are below ~3,100. When it does fire it wedges the vault (memory lpvault-schema-vs-writers F1). |
| E10, E12, E13 | domain / slot / ix_index -1 | STORED | No (u16 read at decoder.ts:263,292; RPC slot; instruction position). |
| E11 | bad kind | REFUSED 23514 | – |
| E14 | deposit with lp_amount NULL | STORED | Yes, by design. Unreadable MintTo is flagged by the fold (position.ts:96-100). |
| P01–P06 | lp_shares / pending / basis / deposited / redeemed / onchain -1 | STORED | No. The fold cannot go negative (position.ts:85-137): inputs are ≥ 0 by CHECK, burned ≤ shares, and removed ≤ basis. onchain is a u64 token balance. |
| P07 | realized_pnl -1 | STORED | Legit loss. |
| P08, P09 | lp_shares NaN / 1.5 (becomes 2) | STORED | No (bigint strings, store.ts:151-156). |
| P10, P11 | event_count -1 / network 'testnet' | STORED | No. network comes from CURRENT_NETWORK. |
| P12 | lp_shares 10^40 | REFUSED 22003 | – |
| V01–V03 | v22_events amount -1 / NaN, network 'testnet' | STORED | Context only. The writer was not traced. |

## 3. CHECK constraints worth adding later, in priority order

All forms below were proven in a rolled-back transaction (`scripts/proposed_checks.sql`, `out/proposed_checks.tsv`, 22 of 22 as expected):

- Valid fills, an i128-max size, liquidation markers and a negative `realized_pnl` are still stored.
- Every bad row listed refuses with 23514.

Ship each one as `ADD ... NOT VALID` followed by `VALIDATE CONSTRAINT`, so existing rows are checked without a long lock.

1. **trades.price > 0, but fix the writer first.**
   - Constraint: `price IS NULL OR (price > 0 AND price < 'Infinity')`.
   - Price 0 is reachable today (T02). If the CHECK lands first, an unpriceable fill makes `insertTradeRows` throw, and the **whole batch** is lost (memory inserttraderows-batch-poison).
   - Order: change webhook.ts:1133 and TradeIndexer.ts:1065,1165 to record the signature in skipped_signatures (or write price NULL). Then add the CHECK.
   - Existing price-0 rows need the backfill script, or the constraint stays NOT VALID.
2. **trades.size.**
   - Constraint: `size IS NULL OR (size > 0 AND size < 2^127 AND size = trunc(size))`.
   - No writer can violate it today, so it is free.
   - It protects volume_24h from NaN poisoning (StatsCollector.ts:624 skip) and from negative or fractional sizes.
3. **NaN-safe form of the existing LP CHECKs.**
   - Constraint: `collateral_atoms <> 'NaN' AND (lp_amount IS NULL OR lp_amount <> 'NaN')`.
   - The current `>= 0` CHECKs claim to guard these columns but do not (E06, E07).
4. **trades.fee and fill shape.**
   - Fee: `fee IS NULL OR (fee >= 0 AND fee < 'Infinity')`.
   - Fill shape: `is_liquidation OR (side IS NOT NULL AND size IS NOT NULL)`. If item 1 chooses "write NULL", leave price out of this one.
5. **lp_vault_positions non-negative and NaN-safe** on lp_shares, pending, basis, deposited, redeemed and onchain, plus `realized_pnl_atoms <> 'NaN'`. It encodes the fold invariant, and a fold regression would then fail loudly.
6. **Range CHECKs matching the decoders.**
   - trades: `asset_index BETWEEN 0 AND 65535`, `leg_index >= 0`, `price_lot_exp BETWEEN 0 AND 15`.
   - lp_vault_events: `domain` changed to integer plus 0..65535, as #392 did for trades (memory F1).
7. **market_stats** volume, usd and count ≥ 0 and `last_price > 0`, all NaN-safe. The indexer already filters these, so this mostly guards other writers. Leave volume upper bounds to #423.
8. **network CHECK** on lp_vault_positions, lp_vault_events and v22_events, to match trades and markets.

Not fixable by a CHECK: the silent rounding of numeric(40,0) (1.5 is stored as 2). Only the writers' bigint strings prevent it.

## Reproduce

Run from this directory. It takes about 15 s and leaves nothing behind except /tmp/idx-bmc-20261211.

```
git -C <wt> archive origin/feat/v22-indexer supabase/migrations | tar -x -C /tmp/bmc-mig
bash scripts/setup.sh /tmp/bmc-mig/supabase/migrations   # PG16 on socket /tmp/idx-bmc-20261211:55761
bash scripts/q.sh -q -f scripts/probe.sql > out/probe.tsv
bash scripts/q.sh -q -f scripts/proposed_checks.sql > out/proposed_checks.tsv
bash scripts/stop.sh
```
