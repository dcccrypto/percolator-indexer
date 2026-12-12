# Cold lot_exp cache on the REAL startup backfill path (J-20261212-IDX-REPORT-COLDLOTBACKFILLDEVNET). Local scratch only.
D=/tmp/idx-clb-20261212
WT=${CLB_WT:-/Users/khubair/agent-work/wt/J-20261212-IDX-REPORT-COLDLOTBACKFILLDEVNET}   # feat/v22-indexer d55fbca+, dist built with tsc
PG=/opt/homebrew/opt/postgresql@16/bin
PGPORT_S=56751
DB=clb
PREST_BIN=$D/prest/postgrest
PREST_PORT=56752
PROXY_PORT=56753              # /rest/v1 proxy (driver process)
RPC_PORT=56754                # fake RPC (driver process)
WRAPPER=6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM   # = vendored SDK PROGRAM_IDS_DEVNET_V22.percolator
TXDIR=$HOME/agent-worker/reports/idx-trader-netpos-vs-chain-20261122/corpus/txs
CHAIN=$HOME/agent-worker/reports/idx-market-row-vs-chain-20261120/recorded-chain.json
LIVE=$HOME/agent-worker/reports/IDX-REPORT-COLDLOTBACKFILLDEVNET/out/live.json
