# @percolator/indexer

Percolator Indexer — market discovery, stats collection, trade indexing, and insurance LP tracking for Percolator perpetual futures on Solana.

## Services

- **MarketDiscovery** — Discovers all on-chain Percolator markets across program IDs
- **StatsCollector** — Collects and stores market statistics (OI, volume, funding rates)
- **TradeIndexer** — Indexes trade events from on-chain transactions
- **InsuranceLPService** — Tracks insurance LP deposits and redemptions
- **HeliusWebhookManager** — Manages Helius webhooks for real-time event streaming

## Quick Start

```bash
pnpm install
cp .env.example .env
# Edit .env
pnpm build
pnpm start
```

## Testing

```bash
pnpm test
```

## Skipped signatures

A row in `skipped_signatures` (source `trade-indexer`, `lp-vault` or `creator-lookup`) is a transaction the indexer moved past without indexing. The table is the re-index list. Each row holds the full signature and the slab (or registry) whose window contained it. `(signature, source)` is unique.

Trade poll path: rows are written only when the window containing the signature commits, immediately before the slab cursor advances. A held window (RPC failure, mass-skip breaker, matcher-context retry) writes no rows; the next poll that commits writes each skipped signature once. LP-vault rows are written after the whole registry window is read and passes its breaker, before reconcile and before its cursor moves. Creator-lookup rows are written at the end of the lookup. The webhook and event-stream paths have no cursor and record immediately.

A signature is skipped when:
- this client cannot read it (error -32015, or a version above the requested one) and its own per-signature retry fails the same way. A batch skips at most 5 signatures, and only if at least one sibling in that batch was read. Otherwise the cursor is held.
- it is a RebalanceReduce (tag 44) that cannot be resolved against the trader's indexed fills.
- it is a TradeCpi fill whose executed size is unverified, when `TRADECPI_UNVERIFIED_SIZE=skip`.

Alerts (Sentry, trade indexer):
- `indexer-breaker-held`: a slab's mass-skip breaker has held its cursor for K consecutive polls. The LP-vault indexer reports the same as `lp-vault-breaker-held`.
- `indexer-window-held`: a trade poll window has stayed held (not committed) for K consecutive polls. Mass-skip holds are excluded. The count clears on commit. The event's extra has `slab`, `polls` and `pendingSkips` (full signatures of skips found in the held window but not yet recorded).

K is `INDEXER_BREAKER_ALERT_POLLS` (default 10).

Fallback: if the table write fails and `SKIPPED_SIGNATURES_FILE` is set, the rows are appended there as JSONL. Otherwise the error log and the Sentry event are the only record. The table is created by `supabase/migrations/20261005120000_skipped_signatures.sql`, which must be applied by hand. Nothing in the deploy applies it.

## Deployment

### Railway
```bash
railway link
railway up
```

### Docker
```bash
docker build -t percolator-indexer .
docker run --env-file .env percolator-indexer
```

## License

Apache-2.0
