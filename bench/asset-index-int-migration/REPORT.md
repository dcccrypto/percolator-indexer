# 20261120120000_trades_asset_index_integer.sql on 1M trades: lock, values, dependents, TS readers

Job J-20261211-IDX-REPORT-ASSETINDEXINTEGERMIGRATION, base feat/v22-indexer 8531477 (supabase/ and src/ are
unchanged since 9d8a905, so this re-measures the same migration file as IDX-REPORT-ASSETINDEXINTTYPECHANGE and adds
the checks for value edges, row equality, TS readers and a lower-lock rollout). Report only. No bug found, so no PR.

## Verdict
- The migration is correct. It rejects nothing and truncates nothing. Every view, function and index path returns
  the same rows afterwards. Every TS reader gets a JS number.
- It blocks writes. On 1M rows it held ACCESS EXCLUSIVE for **80.2 s**. During that time every INSERT and every
  SELECT on trades waited the full 80 s.
- The shadow-column rollout below brings the longest ACCESS EXCLUSIVE hold down to **0.87 s** (step 1) and **0.08 s**
  (the swap). With it, writer p99 stayed at 113 ms over a 235 s migration, and every concurrent write was preserved
  (1853/1853).
- Use the shadow rollout only if the live DB has not applied 20261120120000 yet and trades is large. On an empty
  table (a fresh mainnet DB) the plain ALTER is instant. I did not read the live DB; remote access is out of scope.

## Setup
- PostgreSQL 16.14 (Homebrew), throwaway cluster under /tmp/idx-aiim-20261211, fsync on, default memory.
  Supabase role and publication stub. The host load average was 21-33 on 14 cores, so absolute times are pessimistic.
- The full chain up to the target ran on an empty DB, then the seed, then db/manual 20261115120000. That leaves the
  live-like 8 indexes, including idx_trades_position_lookup_cover and uq_trades_sig_asset_leg (NULLS NOT DISTINCT).
- Seed (scripts/seed.sql):
  - 71 markets and 1,000,000 trades: 1% liquidation markers, asset_index 0..7, 3 legs per signature.
  - 10 edge rows `edge-<v>` with v = -32768, -32767, -1, 0, 1, 7, 255, 256, 32766, 32767. These are the edges of
    everything a SMALLINT can hold, and only those values can exist before the ALTER.
  - created_at avoids a ±30 min band around the 24 h and 30 d cut-offs, so the clock cannot change function output.
  - Heap 269 MB, total 977 MB.
- During the migration two load loops ran (scripts/run.sh):
  - a writer: an INSERT of an indexer-shaped row (asset_index 3) every ~100 ms;
  - a reader: the traderNetPosition position-lookup SELECT every ~100 ms.
  - Each statement's latency was logged.
- A lock monitor polled pg_locks every 10 ms, recording only the locks held by the migration session.
- Command: `scripts/run.sh <DIRECT|SHADOW> <label> 1000000`, then `node scripts/latency.mjs out/<label>` and
  `node scripts/tsparse.mjs out/<label>/rows-after.txt`. Output is in out/pg16-direct-1M and out/pg16-shadow-1M.

## 1. Lock and time on 1M rows (plain migration)
SQL: `BEGIN; ALTER TABLE public.trades ALTER COLUMN asset_index TYPE integer; COMMIT;`

| measure | value |
|---|---|
| ALTER statement | 80.156 s |
| ACCESS EXCLUSIVE held (lockmon, 10 ms poll) | 80.18 s (…852.255 → …932.432), plus ShareLock for the index rebuilds |
| writer INSERT blocked | 80.08 s (one statement; n=5 completed during the 80.6 s window) |
| reader SELECT blocked | 80.09 s |
| errors in the load loops | 0 (blocked, not failed: no statement_timeout was set) |
| heap (total) before → after | 269 MB (977 MB) → 280 MB (979 MB); all 8 indexes rebuilt |

So yes: on a production-sized table it blocks all writes and reads for the whole rewrite. At this host's speed
that is about 80-140 s per 1M rows; IDX-REPORT-ASSETINDEXINTTYPECHANGE measured 105-141 s at load 30-68.
Through PostgREST, anon and authenticated reads would hit their statement_timeout. Indexer inserts queue for the
whole window.

## 2. Values: nothing truncated or rejected
- Before vs after, on the 1M table (rows.sql):
  - `asset_hist` and `asset_minmax` (-32768 | 32767) are identical.
  - The whole-table md5 over every column in id order is identical:
    `trades_all|1000010|96a46a62b732e1ce2611eb7f4b04fdc5`.
  - So every existing value, including the negatives and 32767, is kept exactly.
- Values above 32767 cannot exist before the ALTER, because the SMALLINT column refuses them.
  `range.sql` inserts each value in its own rolled-back transaction:

| value | before (smallint) | after (integer), both runs |
|---|---|---|
| -32769 | 22003 smallint out of range | stored -32769 |
| -32768, -1, 0, 32767 | stored | stored |
| 32768, 40000, 65535 | 22003 smallint out of range | stored exactly |
| 65536, 2147483647 | 22003 | stored (no CHECK on base; range CHECK is #491's area, not touched here) |

## 3. Dependent views, functions and indexes: same rows before and after
Every line in rows-before.txt and rows-after.txt is identical in both runs except `col_type`
(smallint|9 → integer|9 for direct, integer|15 for shadow).

| check (rows.sql) | rows | md5 (same before/after) |
|---|---|---|
| `SELECT … FROM markets_with_stats` | 71 | 9960dc188730656c75e0563c17b6f0f5 |
| `SELECT … FROM volume_24h_by_slab('devnet')` | 71 | 4e0f63e4da9c819c3dcb270d91b3979c |
| `BEGIN; SELECT cleanup_old_trades(30); SELECT count(*)…; ROLLBACK` | 1000010 | 3f905fef… (deleted 0 rows: all seeded rows are < 11.6 days old, so this only proves the function still runs) |
| traderNetPosition.ts:84-92 query, 40 traders, enable_seqscan=off | 8000 | 1782c176a7dcf0e8de6a08372225acfe (Index Only Scan using idx_trades_position_lookup_cover, before and after) |
| (tx_signature, asset_index, leg_index) lookups, 10 edge + 3000 sampled keys | 3010 | 2f66024e59936481177c1232f3cefd31 (Index Scan using uq_trades_sig_asset_leg, before and after) |
| `INSERT … ON CONFLICT (tx_signature, asset_index, leg_index) DO NOTHING` re-insert of the 10 edge rows | 0 inserted | before and after |

- Catalog (catalog.sql, 306-line fingerprint of public):
  - Direct run: the only changed line is the column type. Grants, DEFAULT 0, NOT NULL, index definitions, policies
    and function bodies are byte-identical.
  - Shadow run: the only change is that asset_index moved from attnum 9 to 14 (the last column). Index definitions
    and names are byte-identical.
- No view or function body mentions asset_index. markets_with_stats does not read trades.
- The rest of the chain (20261120210000) applied with rc=0 after both runs.

## 4. TS readers parse the column as a number
- The indexer reads trades only through supabase-js/PostgREST; it has no direct pg client.
- Readers of asset_index:
  - storedLegs.ts:66 selects it, typed `number` at :9, and compares it with `===` against a JS number at :157,
    :174 and :196. A string would silently fail those comparisons.
  - insertTradeRow.ts:219 `.select("tx_signature, asset_index, leg_index")` → tradeKey() at :243 (template string).
  - traderNetPosition.ts:89 uses it only as an `.eq` filter (URL text), so there is nothing to parse.
  - StatsCollector.ts:592 calls the volume_24h_by_slab RPC, which does not return asset_index.
- PostgREST serialises rows with json_agg. scripts/tsparse.mjs JSON.parses the `json_agg` of the storedLegs select
  list (the same text PostgREST returns) and applies the reader comparisons. Result, before and after, in both runs:
  `rows=10 non-number=0 strictEq=10/10 tradeKey=10/10`.
  - `json_typeof(asset_index)` over all 1M rows = `number` only.
  - int2 and int4 both serialise as bare JSON numbers, so nothing changes for readers.
- Not run: a live PostgREST binary. There is none on this host (the old /tmp/wcs-20261120 copy is gone).

## 5. Lower-lock rollout (measured on the same 1M table, under the same load)
Scripts: scripts/shadow-1-add.sql … shadow-4-swap.sql, each run in autocommit. All lock-taking steps use
`SET lock_timeout = '5s'`.

| step | SQL (abridged) | wall | strongest lock on trades, held |
|---|---|---|---|
| 1 add | `ALTER TABLE trades ADD COLUMN asset_index_i4 integer;` + BEFORE INSERT OR UPDATE OF asset_index trigger `NEW.asset_index_i4 := NEW.asset_index` | 1.05 s | ACCESS EXCLUSIVE 0.87 s (611 ms of it was CREATE FUNCTION inside the same transaction; create the function first and this drops to ~0.2 s) |
| 2 backfill | `UPDATE trades SET asset_index_i4 = asset_index WHERE id > $last AND id <= $next …` in 10k-row batches, COMMIT per batch | 212.0 s | ROW EXCLUSIVE only (the brief ExclusiveLock entries are relation-extension locks) |
| 3 index + prove NOT NULL | `CREATE UNIQUE INDEX CONCURRENTLY uq_trades_sig_asset_leg_i4 … (tx_signature, asset_index_i4, leg_index) NULLS NOT DISTINCT` (6.1 s); `CREATE INDEX CONCURRENTLY idx_trades_position_lookup_cover_i4 …` (12.8 s); `ADD CONSTRAINT … CHECK (asset_index_i4 IS NOT NULL) NOT VALID` (ACCESS EXCLUSIVE 0.38 s); `VALIDATE CONSTRAINT` (SHARE UPDATE EXCLUSIVE 0.98 s) | 20.5 s | SHARE UPDATE EXCLUSIVE (does not block writes) |
| 4 swap | `BEGIN; DROP TRIGGER; DROP FUNCTION; ALTER TABLE trades DROP COLUMN asset_index; RENAME COLUMN asset_index_i4 TO asset_index; SET DEFAULT 0; SET NOT NULL (proved by the CHECK, no scan); DROP CONSTRAINT; ALTER INDEX … RENAME TO uq_trades_sig_asset_leg / idx_trades_position_lookup_cover; COMMIT; NOTIFY pgrst, 'reload schema'; ANALYZE trades (asset_index);` | 1.32 s | ACCESS EXCLUSIVE **0.084 s** |

Load during the whole 235.4 s shadow window (latency.mjs):

| | direct (80.6 s window) | shadow (235.4 s window) |
|---|---|---|
| writer INSERT | n=5, max 80,082 ms | n=1798, p50 10.9 ms, p99 113 ms, max 1,817 ms |
| reader SELECT | n=5, max 80,086 ms | n=1998, p50 5.2 ms, p99 23.6 ms, max 927 ms |
| concurrent writes kept, with asset_index right | 61/61 | 1853/1853 (trigger synced every one) |

- Two shadow statements took more than 400 ms:
  - The writer (937 ms) and reader (927 ms) waited on step 1's 0.87 s hold.
  - One writer took 1.8 s at …421-423, during the CONCURRENTLY build. No ACCESS EXCLUSIVE was held then (lockmon), so
    that is host load, not locking.
- Costs:
  - The heap grows from 269 MB to 300 MB (dead tuples until VACUUM).
  - The column moves to the last position, which only matters for `SELECT *` column order.
  - CREATE INDEX CONCURRENTLY waits for every older transaction to end. The first version of this harness proved
    that by hanging behind its own long-running lock-monitor transaction, so run it with no long transactions open.
- Supabase bookkeeping: if the live DB is migrated this way, record 20261120120000 as applied (for example with
  `supabase migration repair --status applied 20261120120000`), so the CLI does not run the ALTER again. On an
  already-integer column the plain file is a no-op anyway (re-apply took 0.15-0.44 s in the earlier report).

## If you just run the plain file instead
`SET lock_timeout = '5s';` before it, in a quiet window. Expect about 80-140 s of total trades blocking per 1M rows
on this class of host. Then run `ANALYZE public.trades;`: ALTER TYPE drops the column's pg_stats. The comment at
migration :5 says "three indexes … are rebuilt"; in fact all 8 are. That is cosmetic, and an applied migration
file should not be edited.
