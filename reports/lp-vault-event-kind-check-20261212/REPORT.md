# lp_vault_events kind/amount CHECK vs writers, real PG16 (feat/v22-indexer b9ad44d)

Job J-20261212-IDX-REPORT-LPVAULTEVENTKINDCHECK, 2026-12-12. Report only: **no 23514 is reachable, so no PR.**

## Verdict

- Every kind the src writes is one of the 4 in the CHECK; every amount is an unsigned bigint (`>= 0` by construction). 0 x 23514 on real PG16 across 153 real devnet batches (x2 replay), 14 synthetic extreme shapes and 78 position rows.
- The v2.2 LP-adjacent tags (96/97 junior tranche, 103 allocate, 107-110 bond, 72 transfer portfolio, 74/78/79/80) are never written: the decoder's `default: return null` (decoder.ts:305-306) drops them. Real devnet has 1x96, 4x97, 32x103, 5x107, 1x108 on the wrapper: **not indexed, but not lost to a CHECK either** (coverage gap, not a constraint gap).
- No later migration changes the CHECK (grep + final catalog, `out/constraints-final.txt`).
- On any insert rejection (23514 or 22003) the indexer **retries forever and wedges that vault**: the cursor is held, the bad tx and every later tx of that vault are never stored, positions are not refolded, other vaults keep running, one `LP-vault sync failed` error + Sentry event per tick. No skip, no crash.
- Only rejections seen are 22003, both known and not proven reachable: `domain smallint` vs u16 >= 32768 (F1 of the 9d8a905 schema report; needs max_market_slots >= 16,385, devnet max domain = 1) and a position sum > 10^40 (needs ~30 u128-max deposits; a landed deposit is <= u64).

## 1. Writers (static, b9ad44d)

One event writer: `SupabaseLpVaultStore.upsertEvents` (src/lpVault/store.ts:286-308), called only from `LpVaultIndexer.syncRegistry` (src/services/LpVaultIndexer.ts:247), which runs in the service (src/index.ts:355) and the backfill tool (src/scripts/backfill-lp-vault.ts:44). Rows are `ev.*` from `decodeLpVaultEvents` (src/lpVault/decoder.ts:314-331).

| kind (decoder.ts) | tag | collateral_atoms | lp_amount | domain | sign |
|---|---|---|---|---|---|
| `deposit` :260 | 75 | ix data `readU128(d,1)` :251/:261 (0..2^128-1) | MintTo `readU64` :262, or null if Transfer != amount | `readU16(d,17)` :263 (0..65535) | unsigned |
| `request_redeem` :270 | 76 | `0n` :271 | `readU128(d,1)` :272 (0..2^128-1) | null :273 | unsigned |
| `execute_redeem` :287 | 77 | Transfer `readU64` or `0n` :290 | Burn `readU64` or null :291 | `readU16(d,1)` :292 | unsigned |
| `cancel_redeem` :299 | 81 | `0n` :300 | Transfer `readU64` or null :301 | null :302 | unsigned |
| (none) | any other | not written (`default: return null` :305) | | | |

`LpVaultEventKind` type = exactly these 4 (decoder.ts:55); store.ts:292 passes `ev.kind` through. Amounts are `bigint.toString()` (store.ts:298-299) of values built only by `readU64`/`readU128` (decoder.ts:163-173: shift/or of bytes, never negative, never NaN). ix_index = `i` or `1000*(i+1)+j` (decoder.ts:321/326), max real 7.

Position writers: `writePosition` (store.ts:350) and `writePositions` (store.ts:452), rows from `computePositionRow` (store.ts:120-170). No CHECK on positions; realized_pnl can be negative (allowed).

## 2. Real PG16 accept/reject

PG 16.14, scratch cluster, Supabase role stub, all 25 supabase/migrations applied in order (25/25 rc 0). Rows produced by the real decoder + real `SupabaseLpVaultStore` row mapping (fake client captures the exact upsert payload), replayed as PostgREST does: `INSERT ... SELECT FROM json_populate_recordset(...) ON CONFLICT ... DO NOTHING|DO UPDATE` as `service_role`. Stored values read back `::text`: 0 diffs (`out/roundtrip*.tsv`).

Real corpus: 595 recorded devnet wrapper txs (6kpg wrapper, whole LP history), 168 events, 153 batches.

| shape | rows | result |
|---|---|---|
| real devnet batches (129 deposit / 21 request / 18 execute) | 168 | 153/153 accept |
| same batches replayed (idempotency) | 168 | 153/153 accept (DO NOTHING) |
| largest real: deposit collateral 3,000,000,000; lp 2,979,756,843; execute out 999,999,999 | | accept |
| S01 deposit amount u128 max (no Transfer CPI), mint u64 max | 1 | accept |
| S02 deposit u64 max, Transfer=Mint=u64 max | 1 | accept |
| S03 deposit Transfer != amount -> lp_amount null | 1 | accept |
| S04 deposit 0, no CPIs (lp null) | 1 | accept |
| S05 deposit domain 32767 | 1 | accept |
| S06 deposit domain 32768 | 1 | **reject 22003** smallint |
| S07 deposit domain 65535 | 1 | **reject 22003** smallint |
| S08 request shares u128 max | 1 | accept |
| S09 request shares 0 | 1 | accept |
| S10 execute Transfer=Burn=u64 max | 1 | accept |
| S11 execute no CPIs (0, null), domain 65535 | 1 | **reject 22003** smallint |
| S12 cancel u64 max | 1 | accept |
| S13 cancel no Transfer (null) | 1 | accept |
| S14 deposit by CPI at top 255 / inner 999 (ix_index 256999) | 1 | accept |
| S15 every other tag 0..255 (incl. 74,78-80,96,97,103,107-110) | 0 | nothing emitted |
| real positions (71, one statement) | 71 | accept |
| P01 one u128-max deposit / P02 two (2^129) | 1+1 | accept |
| P03 30 u128-max deposits (sum > 10^40) | 1 | **reject 22003** numeric overflow |
| P04 30 u64-max deposits (largest landable) | 1 | accept |
| P05 realized negative / P06 burn > indexed / P07 request u128 max + cancel | 3 | accept |

23514 count: **0**.

## 3. Later migrations

Only 20260929120000 defines or alters lp_vault_events/positions. 20261015120000 (sync cursor) mentions them in comments only; 20261119120000 grants on lp_vault_sync_cursor only. Final catalog: `kind_check`, `collateral_atoms_check`, `lp_amount_check`, PK unchanged.

## 4. What the indexer does on 23514 / 22003

Real `LpVaultIndexer` + store whose `upsertEvents` runs the PostgREST-shaped upsert on the scratch PG and throws the same `lp_vault_events upsert: <msg>` (store.ts:307). Vault with txs ok / BAD / ok, 4 ticks (`out/handling.json`):

| scenario | every tick | cursor | stored | position |
|---|---|---|---|---|
| control | tick 1 stores 3 | tx3 | 3 | 6,000,000 |
| domain 40000 (22003) | tx1 ok, tx2 rejected | null (held) | tx1 only | never written |
| kind 'junior_withdraw' (forced, 23514) | same | null | tx1 only | never written |
| collateral '-1' (forced, 23514) | same | null | tx1 only | never written |

Path: throw at store.ts:307 -> not caught in the poison-tx try (LpVaultIndexer.ts:231-240, that covers getTransaction only) -> escapes `syncRegistry` before `recomputePosition` (:260-261) and `commitCursor` (:283) -> caught per vault in `tick` (:161) -> `reportVaultFailure` (:317, logger.error + captureException). Next tick re-reads the same window: retry forever, that vault's Earn data frozen, other vaults unaffected, no skipped_signatures record, no crash. Rows of earlier txs in the window are stored (idempotent) but not folded.

## Gap list

1. None for kind / sign: CHECK matches the writer set exactly (4 = 4, no dead value, no negative path).
2. v2.2 tags 96/97/103/107-110 are not decoded at all (product scope, not a constraint issue).
3. 22003 domain smallint (F1, 9d8a905) wedges a vault if domain >= 32768 ever lands; not proven reachable (UNRESOLVED: program bound = 2 x max_market_slots, capacity-limited).
4. 22003 position sum overflow > 10^40: theoretical only.
5. Wedge-on-reject behaviour (section 4) makes any future CHECK/writer drift a vault-wide stall rather than a single lost event.

## Rerun

```
scripts/setup.sh <wt>/supabase/migrations        # scratch PG16 on /tmp/idx-lvek-20261212:55771
LVEK_WT=<wt> NETWORK=devnet PROGRAM_ID=6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM <wt>/node_modules/.bin/tsx scripts/capture.mts out   # ~2 min
node scripts/gen-sql.mjs out/rows.json out/probe.sql && scripts/q.sh -q -f out/probe.sql   # ~5 s
LVEK_WT=<wt> ... tsx scripts/handling.mts out    # ~1 min
scripts/stop.sh
```
Corpus: ~/agent-worker/reports/IDX-DIFF-REPORT-LPVAULTDECODERDEVNET/live/tx + idx-lp-reconcile-batch-vs-devnet/out/txcache.
