# Ingest lag on devnet: v2.2 trade confirm to `trades` row (J-20261212-IDX-PERF-REPORT-INGESTLAGDEVNET)

Code: feat/v22-indexer **b9ad44d** (`src/` and `supabase/` are byte-identical to the branch head d55fbca). Real `src/index.ts`
was run via tsx against **public devnet** (`api.devnet.solana.com`, keyless) through a read-only logging forwarder, with a scratch
PG16 + PostgREST 16.6 that had all 25 `supabase/migrations` applied (0 failures). Wrapper: 5NGgnU2j (live v2.2), 34 markets.
Run: 2026-12-12 21:08:13 to 22:08:07 GMT (**60.0 min**). Path: **poll only.** No webhook was used, because Helius needs
a public URL and a key, and the run had neither. The Atlas WS stream was also off.

## Headline

- **0 trade rows, and that is correct.** The 5NGg matcher (DfTxJUT5, which carries every TradeCpi trade) had **0 transactions**
  in the run window (`window.mjs`, 1 page; its newest tx is older than the window). So **p50/p95/max lag per `trades` row
  cannot be measured from this hour of devnet: n = 0.** The indexer's own `/health/lag` agrees: 3 txs were indexed, all from the
  backfill and about 32 days old, and it sat 11.58 M slots behind the chain at the end.
- **Measured proxy: every tx that landed on a market slab during the run (n = 182, cranks).** It splits into two stages:
  - **Chain to first `getSignaturesForAddress` sighting: p50 659 s, p95 1,888 s, max 3,176 s, mean 757 s.**
  - **Chain to `getTransaction` answer: 0 of 182 fetched within the run.** A trade landing in this hour would have reached
    `trades` **more than 60 min** after confirmation, or never within the run.
- **RPC:** 8,196 HTTP requests = **136.7 HTTP/min** (306.6 JSON-RPC elements/min, counting batches).
  - **7,213 were 429s (88.0%, 120.3/min).** Other errors: 0. Upstream calls over 10 s: 0.
  - The stall is pure rate limiting: every minute had at least one 200, but only 12% of requests succeeded.
- **Poll interval:** configured at 300 s (`TRADE_POLL_INTERVAL_MS` default).
  - Measured per-slab revisit: **p50 1,151 s, p95 2,377 s, mean 1,177 s.** That is 37 revisits over 32 visited slabs.
  - 2 of the 34 slabs were never visited, and 11 slabs were visited only once in 60 min.
  - Passes ran back to back: `pollInFlight` (TradeIndexer.ts:434) skipped every 300 s tick, so there was no idle gap over 60 s
    between `getSignaturesForAddress` calls.
- **RPC calls per pass** (the hour was one continuous pass, from backfill straight into polls): 2,205 `getSignaturesForAddress` HTTP
  (1,776 of them 429), 1,209 `getTransaction` batches of 10 (1,121 of them 429 = 92.7%), and 1,058 single `getTransaction`
  (845 of them 429).
  - Over the hour that is 36.8 `getSignaturesForAddress` per minute.
  - At 34 markets (69 slab visits) that is about 32 `getSignaturesForAddress` HTTP per market visit (paging, 429 retries and the creator walk together), against 1 for a quiet market with no 429s
    (see rpc-budget-per-poll memory).

| method | HTTP | 429 | elements |
|---|---:|---:|---:|
| getProgramAccounts | 3,072 | 2,987 | 3,072 |
| getSignaturesForAddress | 2,205 | 1,776 | 2,205 |
| batch[getTransaction] | 1,209 | 1,121 | 11,396 |
| getTransaction | 1,058 | 845 | 1,058 |
| getSlot | 333 | 258 | 333 |
| getAccountInfo | 202 | 129 | 202 |
| getMultipleAccounts | 66 | 59 | 66 |
| getTokenAccountsByOwner | 51 | 38 | 51 |

Boot (measured from the log before it was lost; see Caveats):
- Discovery found 68 accounts at 21:09:15.
- The first trade backfill found **no markets** at 21:09:20, because StatsCollector had not registered any yet. It waited for the next
  300 s tick and started at 21:14:15 with 22 markets.
- The backfill finished at **21:36:12 (22 min, about 1 market/min)**, with only 2 cursors committed. The rest were held after
  `getParsedTransactions failed — ... rate limits`.

## Top 3 lag contributors

Shares are of the measured chain-to-sighting mean of 757 s. The fetch stage is reported separately, because it never completed.

1. **Slow serial pass under 429s: 58% (438 of 757 s).**
   - Measured: the slab revisit mean is 1,177 s against the 300 s timer, so the expected wait is 588 s against an ideal 150 s.
   - Where: `src/services/TradeIndexer.ts`.
     - :455-457 polls one market at a time.
     - :144-146 wraps each `getSignaturesForAddress` in `withRetry` (maxRetries 3, baseDelay 1 s) on top of web3's own 429 backoff.
     - :308-311 runs every call through a single `RpcLimiter` (125 ms pacing plus 429 backoff).
     - :434 skips a whole tick while a pass is still running.
   - Why it is slow: the same per-IP budget is shared with discovery and the LP vault scan. `getProgramAccounts` was 37.5% of all
     HTTP and 97% of those calls were 429s. The sources are `MarketDiscovery.ts:39/46` (full scan every 300 s, about 45 gPA;
     light scan every 60 s), `lpVault/chain.ts:81` via `index.ts:360` (every 30 s), and the creator walk in
     `db/autoMarketFields.ts`.
   - **Change:** replace the 34 per-slab `getSignaturesForAddress` calls with one paged `getSignaturesForAddress` on the wrapper
     program id (every trade tx invokes 5NGg), then fan the signatures out to slabs from the parsed tx.
     **Expected:** about 34 to 1-2 calls per pass, and a pass bounded by tx fetches rather than market count. The revisit time
     would fall to about the timer (300 s). Mean sighting wait would go from about 588 s to about 150 s, with p95 about 300 s.

2. **Poll interval of 300 s: 20% (150 of 757 s, the uniform-arrival mean wait at the configured timer).**
   - Where: `src/lib/indexerEnv.ts:17-18` (fallback 5 min), used by `src/services/TradeIndexer.ts:198` and `setInterval` at :330.
     The poller is "backup mode" because the webhook is meant to be primary, but no webhook runs on devnet without a key.
   - **Change:** after (1), set `TRADE_POLL_INTERVAL_MS=30000` for devnet. Alternatively, enable the existing Atlas WS
     `EventStreamService` (`HELIUS_ATLAS_WS_URL`, index.ts:369) as the primary path.
     **Expected:** mean wait 150 s to 15 s at the same per-pass cost, or seconds with the stream.

3. **All-or-nothing batch `getTransaction` with the cursor held: the post-sighting stage did not finish for 0 of 182 txs (more than 60 min).**
   - Where: `src/services/TradeIndexer.ts:550-554` sends batches of `TX_BATCH_SIZE` 10 (:204) through `fetchBatchCached`.
     A 429 on the HTTP batch fails all 10 signatures. 92.7% of batches were 429s.
   - The cursor is then held (:574, "cursor not advanced, will retry next poll"). The next visit, 1,177 s later on average,
     refetches the whole window from the oldest signature. On top of that, 2,987 of 3,072 gPA were also wasted.
   - The 337 successful tx answers were all history: 0 were txs that confirmed during the run.
   - **Change:** on a 429'd batch, fall back to single `getTransaction` calls through the limiter. Then process and commit the
     cursor up to the last contiguous fetched signature instead of holding the whole window.
     **Expected:** in this run single `getTransaction` calls succeeded 20% of the time (213 of 1,058), against 7.3% for
     batches (88 of 1,209). A held window would then advance a prefix on every visit instead of all-or-nothing, so recent
     txs get fetched within a few visits and the lag tracks (1)+(2).

A smaller, boot-only item: when markets are empty at boot, the first backfill waits a full 300 s tick
(TradeIndexer.ts:324 `setTimeout(5_000)` then "No markets found for backfill yet"). This cost 295 s here. A retry after the
StatsCollector first register would remove it.

## Rerun

Harness: `~/agent-worker/reports/IDX-PERF-REPORT-INGESTLAGDEVNET/`, also copied to branch `bench/ingest-lag-devnet/`.

```
git worktree add --detach /tmp/ilag-wt-b9ad44d b9ad44d && (cd /tmp/ilag-wt-b9ad44d && npx -y pnpm@10 install --frozen-lockfile --offline)
H=~/agent-worker/reports/IDX-PERF-REPORT-INGESTLAGDEVNET; . $H/env.sh
bash $H/pg.sh start && bash $H/apply.sh && node $H/mkjwt.mjs $D
launchctl submit -l ilag.run -- /bin/bash $H/run.sh <name> 60     # default priority; run.sh starts PostgREST + fwd.mjs + src/index.ts
# when out/<name>/done exists:  launchctl remove ilag.run   (submit RESTARTS the job; run.sh now refuses a 2nd run into the same dir)
psql ... -c "select slab_address from markets" > $H/out/<name>/markets.txt   # (pg.sh psql -d ilag -At)
node $H/summ.mjs $H/out/<name> > $H/out/<name>/summary.json
node $H/window.mjs DfTxJUT5BbERs1tR33dP82kaUJ1NLymRxXErXAYXcDam $(cat out/<name>/start) $(cat out/<name>/done)   # ground-truth trade count
```

How `summ.mjs` measures:
- It joins `trades.created_at` (DB `now()` at insert) to the blockTime the forwarder saw for the same signature.
- It splits rows into live (confirmed after boot) and history.
- It breaks live rows into three stages: poll wait (first sighting), sighting to tx fetch, and fetch to row.
- It also gives the slab-tx sighting proxy used above.

When devnet has trades in the window, the per-row p50/p95/max table fills in by itself.

## Caveats

- **launchd re-ran `run.sh` 3 s after it finished.** The rerun truncated the DB and overwrote `idx.log`. I removed it at
  22:08:15 and killed my own PIDs.
  - Run 1 data was kept and split by timestamp (`out/r1c/`): `rpc.jsonl` (8,196 of 8,222 lines are before `done`),
    `sigtimes.jsonl`, `lag.jsonl`, `trades.csv` (0 rows) and `counts.txt` (34 markets, 0 trades, 0 v22_events, 2 cursors).
  - The boot and backfill timestamps above come from log reads taken during the run.
  - `run.sh` now refuses a second run into the same directory.
- The `getSignaturesForAddress` sightings include the StatsCollector creator walk on slab addresses, not only the trade
  poller. This makes the sighting numbers a **lower bound** on the poller's own wait.
- Contributor (1) is assumed to be the 429-driven pass length. Its share uses the uniform-arrival model: wait = revisit / 2.
- `apply.sh` still adds `markets.keeper_status` by hand before 20261001020000, which is an inherited harness patch. It uses
  IF NOT EXISTS, so it does nothing if the column is already there.
- No PR was opened, because this is a report job.
