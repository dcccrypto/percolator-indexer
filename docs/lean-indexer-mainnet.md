# Lean indexer on mainnet-beta

The same `src/lean/service.ts` serves devnet and mainnet-beta. Only the stack manifest and the environment differ; nothing is hard-coded to a cluster.

## What decides the cluster
- The stack manifest (`percolator-lean-stack/1`): `network` is `devnet` or `mainnet-beta`, `genesisHash` must be that cluster's genesis hash
  (devnet `EtWTRABZ...`, mainnet-beta `5eykt4Us...`). Program ids and the dex come from `programs.*.id` / `dex` only.
- `LEAN_CLUSTER` must equal the manifest's network when set, and is REQUIRED for a mainnet-beta manifest (`mainnet` is accepted as an alias).
- Every RPC endpoint (primary, fallbacks, fallback file) must answer `getGenesisHash` with that cluster's hash at start-up. One wrong endpoint refuses the start; an unreachable one is dropped.

## What mainnet-beta adds (all refuse to start, before the database file is opened)
- the manifest has no `UNSET` / `<placeholder>` value and no `mock` mode (use `deploy/config/validate-manifest.mjs --strict` first);
- `LEAN_RPC_URL` is set (there is no public default on mainnet) and every endpoint is `https://` (loopback excepted, for a local test validator);
- the SQLite file is bound to the cluster (`meta.genesis`). A file that served devnet is refused on mainnet and the other way round; a file from before the binding that has history is treated as devnet.
  Use one `--db` per cluster.
- CORS: no `Access-Control-Allow-Origin` unless `LEAN_INDEXER_CORS_ORIGINS` names origins (or `*` on purpose). Devnet keeps the open default.

A manifest may leave RiskController out of a release (`programs.risk_controller.id = NOT_DEPLOYED`): it is then neither decoded nor polled. LongTailVault is not indexed by this service on any cluster.

## RPC
Free tier now: the public endpoint is enough on devnet. Mainnet needs a keyed provider for the primary (history backfill is many `getTransaction` calls) and at least one fallback from a second provider.
Endpoint urls are scrubbed from every log line, `/health` body and error response (`rpc-util.ts`). Provider options and costs: `deploy/config/STACK-OPTIONS.md` in percolator-lean.

## Not covered
The Supabase / Helius-webhook indexer (`src/index.ts`) keeps its own `NETWORK` flag (`devnet | testnet | mainnet`, `mainnet-beta` is not an alias there); this document is about the Lean service only. Retention / backup of the SQLite file is an operator task.
