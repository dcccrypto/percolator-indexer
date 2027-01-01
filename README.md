# Percolator indexer

Trade history, markets and charts data for [Percolator](https://devnet.percolator.trade), an exchange for perpetual futures on Solana, written in [Lean](https://lean-lang.org) around [Toly's Percolator engine](https://github.com/aeyakovenko/percolator-lean). It reads the [programs'](https://github.com/dcccrypto/percolator-lean/tree/rw/launch) transactions and accounts from the chain, keeps them in SQLite and serves them as JSON over HTTP. It only reads.

**Not audited. It runs on devnet with test money only.**

Program ids and the public address: [devnet.percolator.trade/developers](https://devnet.percolator.trade/developers).

## Try it: ask the public devnet indexer

```bash
curl "https://devnet-indexer-aws.percolator.trade/lean/markets?limit=1"
```

| Endpoint | What it gives |
|---|---|
| `/lean/markets` | Markets it knows |
| `/lean/trades?trader=&market=&limit=` | Fills and liquidations, newest first |
| `/lean/events?actor=&market=&kind=&limit=` | On-chain events, newest first |
| `/lean/candles?market=&secs=` | Price candles |
| `/lean/market-stats` | Figures for all markets |
| `/health` | Whether it is up to date |

## What devnet runs

[`src/lean/service.ts`](src/lean/service.ts), from this branch (`idx/pool-closes`). The main settings are listed at the top of that file.

## Run your own

Needs Node 22.12 or newer, git, curl, and a devnet RPC node.

```bash
git clone -b idx/pool-closes https://github.com/dcccrypto/percolator-indexer && cd percolator-indexer
npx pnpm@10 install --frozen-lockfile
curl -sSfO https://raw.githubusercontent.com/dcccrypto/percolator-infra/main/hosts/manifest/devnet2/stack-manifest.public.json
npx pnpm@10 exec tsx src/lean/service.ts --stack stack-manifest.public.json --db lean.sqlite
# in another terminal
curl http://127.0.0.1:8791/health
```

It answers at once with `"status":"catching-up"` until it has read the history. On the free public node that takes a very long time, so give it a node of your own: `LEAN_RPC_URL=https://...` in front of the command.

## Test it

```bash
npx pnpm@10 build && npx pnpm@10 test
```

## The other repositories

| Repository | What it is | Branch devnet runs |
|---|---|---|
| [percolator-lean](https://github.com/dcccrypto/percolator-lean/tree/rw/launch) | Programs and proofs | `rw/launch` |
| [percolator-launch](https://github.com/dcccrypto/percolator-launch/tree/longtail/ux-1226) | The website | `longtail/ux-1226` |
| [percolator-sdk](https://github.com/dcccrypto/percolator-sdk/tree/rw/core-rewrite/lean) | TypeScript client (`lean/`) | `rw/core-rewrite` |
| [percolator-oracle-keeper](https://github.com/dcccrypto/percolator-oracle-keeper/tree/rw/longtail-keeper) | Keeper, and [price robots](https://github.com/dcccrypto/percolator-oracle-keeper/tree/rw/feed-room-devnet) | `rw/longtail-keeper`, `rw/feed-room-devnet` |
| **percolator-indexer** (here) | Trade history and public data | `idx/pool-closes` |
| [percolator-infra](https://github.com/dcccrypto/percolator-infra) | Hosting | `main` |

Devnet's servers run pinned commits of these branches (named in percolator-infra's [`images.yml`](https://github.com/dcccrypto/percolator-infra/blob/main/.github/workflows/images.yml)), so a branch can be ahead of what runs.

## Found a bug?

Thank you, please tell us. [Open an issue](https://github.com/dcccrypto/percolator-indexer/issues) with what you did, what you expected and what you saw; a transaction signature helps a lot.

If it could lose someone money, or let someone do what they should not, please **report it privately** instead: [report a vulnerability](https://github.com/dcccrypto/percolator-launch/security/advisories/new). That one form covers the website, the programs and the servers.

## Licence

[Apache-2.0](LICENSE).

---

<details>
<summary>Reference for the earlier indexer (<code>src/index.ts</code>, for the programs before Lean; not what devnet.percolator.trade uses)</summary>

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

## v2.2 support (wrapper VERSION 19)

- Account geometry is **VERSION-keyed**, from the SDK layout tables (`src/layout/resolve.ts`, `src/layout/portfolio.ts`): v2.1
  is VERSION 18 (header 758 B, slot 2,325 B, portfolio 9,563 B, leg 152 B), v2.2 default (engine 514e416d variant D) is VERSION 19 (790 / 2,725 /
  10,607 / 217). Live pre-migrate markets are still variant B (806 / 2,661 / 4,059). No offset is a literal in the indexer. An unknown VERSION is a loud, per-market skip (error log, counter
  `indexer_unknown_layout_total`, Sentry once) and never stops the other markets.
- New activity goes to the `v22_events` table (`supabase/migrations/20261007120000_v22_events.sql`, **applied by hand**, RLS on, no
  anon grants). Until it is applied the writer logs one error per 10 minutes and drops the events; nothing else is affected.
- **Wrapper log events** (fills, reductions, value moves; wrapper `docs/v22-fill-events.md`, release/v22-wrapper-rem c6ee0b6e) are decoded from
  `meta.logMessages` by `src/parsers/v22FillEvents.ts` and written to the same table with kinds `fill_event` / `reduce_event` / `move_event`
  (MOVE subs 1..4 incl. `g9_restore_pnl`) by `supabase/migrations/20261009120000_v22_log_events.sql` (**applied by hand, after the first
  migration**; until then the log events are dropped with one error per 10 minutes and the instruction events are unaffected). Rules:
  successful transactions only; each log element is one atomic line; a frame is pushed only on `Program <canonical key> invoke [depth = stack + 1]`
  and popped only on the top-of-stack id, and a `Program data:` line counts only inside a pinned wrapper frame (`config.allProgramIds`), so a
  matcher cannot forge an event; any inconsistency, `Log truncated` or null logs make the transaction's events **unknown**, recorded as an
  `events_unknown` marker (only for a market known to be VERSION 19) so its positions can be reconciled from account state, never as "no fill";
  unknown kinds / versions / subs / reasons are skipped and counted. Volume is `executed_q` at `price_e6` only (`notional_e6`);
  `requested_q` and the matcher's quote are stored as `*_untrusted`; `fee_atoms_total` is both portfolios' fee, not revenue. Events are written
  by the Atlas stream and the poll path (jsonParsed meta carries the logs) and by the webhook only when a delivery carries `logMessages`
  (the enhanced payload normally does not). Log-event rows use `inner_index = 1,000,000 + ordinal`, so the unique key is unchanged.
  Not recorded: tags 74 / 117 / 120 / 121 / 122 and the G9 allowlist account (governance, not activity).
- Discovery and the light pass: the light registration slice is derived from the SDK table as the largest registration prefix over every VERSION
  (v2.1 1,862 B, v2.2 1,910 B = 592 + 806 + 512, large enough for the live 806-byte header; default D prefix is 1,894 B), so a v2.2 market of any capacity (live 4,059 or default 4,107 / 6,832 / 9,557 / 12,282 / 15,007 B) registers
  with the same fields from the slice as from the whole account.
- `@percolatorct/sdk` is currently the vendored `vendor/percolatorct-sdk-9.0.0-candidate.tgz` (built from
  `dcccrypto/percolator-sdk#752` @ d0d490b3, default layout D 790/2725/4107). Replace it with the published 9.x when it exists.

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

</details>
