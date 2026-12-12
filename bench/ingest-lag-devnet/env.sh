# Shared constants for the ingest-lag devnet harness (J-20261212-IDX-PERF-REPORT-INGESTLAGDEVNET). Local scratch DB only.
D=/tmp/idx-ilag-20261212
WT=${ILAG_WT:-/tmp/ilag-wt-b9ad44d}   # detached feat/v22-indexer b9ad44d + pnpm@10 install --frozen-lockfile --offline
PG=/opt/homebrew/opt/postgresql@16/bin
PGPORT_S=56471                # scratch PG16: unix socket in $D only
DB=ilag
PREST_BIN=/tmp/rats-20261211/prest/postgrest/16.6/bin/postgrest
PREST_PORT=56472
PROXY_PORT=56473              # fwd.mjs: strips /rest/v1 -> PostgREST
RPC_PORT=56474                # fwd.mjs: logging JSON-RPC forwarder -> public devnet (get* only)
IDX_PORT=56475                # indexer HTTP (/health, /lag)
WRAPPER=5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe   # live v2.2 devnet wrapper
UPSTREAM=https://api.devnet.solana.com
