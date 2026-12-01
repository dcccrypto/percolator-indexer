# IDX-DIFF-REPORT-TWOMARKETSWEEPCROSSPATH: liquidation keys across poll, stream and webhook

Base: feat/v22-indexer @ 6d01ce4. Scratch only: no PR, no src edits.

## Harness

`tests/_sweepdiff/sweepdiff.test.ts` sends each fixture through the three real entry points. Only the DB writers (`insertV22Events`, `insertTradeRows`) are captured:

- **poll:** `TradeIndexerPolling.processTransaction` runs once per unblocked registry slab, with programIds {ETDLAd, 6kpg}.
- **stream:** `EventStreamService.handle` gets the tx through a fake Atlas socket, with knownSlabs = registry and programId = 6kpg.
- **webhook:** `webhookRoutes(discovery).fetch` gets a POST. The payload is `enhancedFromParsedTx` plus logs, and the real `txsFromChain` reads the chain tx through a mocked `getParsedTransactions`.

For every path pair it diffs the v22_events keys (signature, ix_index, inner_index) and the trades keys (tx_signature, asset_index, leg_index), plus the rows under each key. It then replays all three paths' writes through an ignoreDuplicates upsert. A logical event (kind | slab | asset | actor | amount | reason) that the union holds more often than any single path wrote it counts as a double count.

Run: `SWEEPDIFF_OUT=out.json npx vitest run tests/_sweepdiff/sweepdiff.test.ts --maxWorkers=4` (8/8 pass, about 8 s). Raw output is in `out-6d01ce4.json`.

## Results (8 fixtures x 3 paths = 24 path runs, 24 pair diffs)

| Fixture | key/row diffs | double count | lost |
|---|---|---|---|
| F1 synthetic 2-market sweep (A,B) | 0 | 0 | 0 |
| F2 3-market sweep (A,B,C) | 0 | 0 | 0 |
| F3 3-market, B blocked, C unknown | 0 | 0 | 0 |
| F3b 3-market, A blocked (first event gated), C unknown | 0 | 0 | 0 |
| F4 fill + liq on the same asset (A/0), fill after liq | 0 | 0 | 0 |
| F4b fill + liq on the same asset, fill before liqs | 0 | 0 | 0 |
| F5 ETDLAd crank liq (D) + 6kpg sweep in one tx | **12** | **2 v22_events rows** | 0 |
| F6 router CPI: A+B liquidated in ONE top-level ix | 0 | 0 | **1 trades marker (all paths)** |

On fixtures F1 to F4b and F6 the three paths produce identical keys and rows. On F1 the v22_events keys are (6, 1000000) and (16, 1000001), and the trades legs are 1600 and 2600, as the LIQ-2 and LIQ-3 tests pin.

### F5: v22_events key split, stream vs poll and stream vs webhook (latent)

- **What happens:** poll and webhook attribute the ETDLAd frame's token, so it uses up ordinal 0, and A/B get inner 1000001/1000002. The stream attributes only 6kpg, so A/B get 1000000/1000001. Under the upsert both of A's and B's reduce_event rows (reason 3) are stored twice. The trades markers do not split: legs 1700/2700 agree on every path, because `1000 + ix*100 + ord` does not use the tx-wide ordinal.
- **Diffs (12):**
  - poll/stream: 5 v22 keys plus 1 trades key.
  - webhook/stream: the same 6.
  - poll/webhook: 0.
  - Of the 12, 4 are D rows that the stream never indexes, because it subscribes to one program. 8 are the A/B key splits.
- **Cause:**
  - `src/services/EventStreamService.ts:211` and `:232` give the stream `[this.deps.programId]` only.
  - `src/services/TradeIndexer.ts:841-842` gives the poll the full `getProgramIds()` set; `src/routes/webhook.ts:712-713` gives the webhook `PROGRAM_IDS`.
  - `src/parsers/v22FillEvents.ts:484` attributes tokens per wrapperIds, and `:449`/`:530` hand out tx-wide ordinals over the attributed tokens.
- **Not reachable on devnet today:** the 30 most recent ETDLAd devnet txs (2026-11-29 18:24 to 2026-11-30 16:38 UTC, `etdlad-probe.mjs`) have 0 `Program data:` tokens under an ETDLAd frame, 0 decodable v2.2 tokens, and 0 txs that also invoke 6kpg. A split needs ETDLAd to emit a decodable v2.2 event token (a token that fails to decode uses up no ordinal) in the same tx as a 6kpg event. It also needs a deployment where ETDLAd is in `getProgramIds()` but the stream runs on 6kpg. So this is not a proven double count on base, and no PR was opened.

### F6: trades marker collision under a router CPI (loss, not a double count; same on all paths)

A and B are liquidated through CPI inside one top-level instruction. Both markers get `1000 + 0*100 + 0 = 1000` (`src/services/v22LogEvents.ts:56`; the limit is documented at `:54-55`), so the ignoreDuplicates insert drops B's marker. The v22_events rows stay distinct (1000000/1000001). All three paths agree, so this is no cross-path diff. A previous report found that devnet has 0 multi-market event txs.

## Verdict

There are 0 cross-path diffs on the 6 fixtures in scope (the goal's 4 plus 2 variants). Two synthetic edge fixtures show a v22_events double row (F5) and a lost trades marker (F6), but neither can be reached on devnet today. No proven double count on base, so no fix, test or PR.
