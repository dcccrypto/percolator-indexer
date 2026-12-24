# Lean fixtures

`m1-local/` is the committed Core-only capture (percolator-lean d8dee78, lean-svm 4adb202, local surfpool): `txs.jsonl` (transaction +
exact pre/post account bytes from `surfnet_getTransactionProfile`), `journey.jsonl` (the e2e's own rows, the independent oracle),
`manifest.json`. `tests/lean/fixture.ts` loads it.

## Hook: adding the RiskController v8 / Launcher v10 / FeedRelay v3 journey capture

No such capture exists yet. The journey lane produces it (create market via Launcher, deposit, RC trade, relay crank, close, withdraw);
drop it in as `tests/fixtures/lean/rc-v8-journey/` with the SAME file layout as `m1-local/`:

* `txs.jsonl`: one JSON object per line `{ signature, slot, blockTime, tx, accountStates }`, `tx` = `getTransaction(..., { encoding:
  "jsonParsed", maxSupportedTransactionVersion: 1 })` (inner instructions must carry `stackHeight`; the decoder needs it to find the
  CPI parent), `accountStates` = `{ pubkey: { pre: {data: base64}|null, post: {...}|null } }` (may be `{}`: the decoder must also work
  without it, see below).
* `manifest.json`: `{ programs: { core, vault?, insurance?, reward?, riskController, longTailVault?, launcher, feedRelay } }`.
* `journey.jsonl`: `{ id, what, ok, sig, ... }` rows from the e2e (trader, side, size, price expected per trade signature).

Then add `tests/lean/rcJourney.test.ts` (copy the shape of `decode.journey.test.ts`) asserting, per signature: the `trades` row's
`trader` is the user (never the RC PDA), no `unresolved` entry with `rowWritten = false`, `rc_drain` / `rc_split` produce zero `trades`
rows, the Launcher `market_created` has `deployer` = the creator and the market is `unverified` until `market_activated`, and each
`relay_crank` carries the price / funding units the e2e logged. Run every transaction twice, once with `accountStates` and once with
`states = () => undefined` (what `src/lean/ingest.ts` has), and assert the second run keeps every row but the fee.
`tests/lean/synth.ts` builds synthetic equivalents and `tests/lean/ingest.test.ts` shows the RPC-shaped form.

## journey/ (RC v8 + Launcher v10 + FeedRelay v3 journey, local simnet)

Captured by `~/leanmig/e2e/m2/capture-fixture.mts <journey out dir> <this dir>` after `e2e/journey/run-journey.sh --fresh <id>`: `txs.jsonl` (jsonParsed
transaction + surfpool pre/post account bytes per signature, failed probes included), `manifest.json` (program ids of that stack),
`facts.json` (what the journey knew independently of the decoder: traders from the step labels and signers, Core funding index and relay paid
counter read with the SDK, Dex fee total per snapshot, per-landing funding units). `tests/lean/rcJourney.test.ts` replays it with and without
account state; `M2_JOURNEY_FIXTURE=<dir>` replays another capture of the same shape (e.g. a keeper-run capture).
