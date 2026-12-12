#!/bin/bash
# run.sh <wt> <seconds>: real dist/index.js (NETWORK=devnet) -> counting forwarder -> public devnet RPC, and
# -> /rest/v1 proxy -> local PostgREST 16.6 -> scratch PG16 (pg.sh start 16; apply.sh 16 ssn; pg.sh prest-start 16 ssn).
# Only PIDs started here are signalled. Output in /tmp/ssn/run.
export PATH=/opt/homebrew/bin:/usr/bin:/bin
WT=$1; SECS=${2:-1800}
H=$(cd "$(dirname "$0")" && pwd)
O=/tmp/ssn/run
# launchctl submit relaunches the job when it exits: a second start would truncate the first run's logs. Run once only;
# `launchctl remove <label>` after $O/done appears. (Learned the hard way on 2026-12-12.)
[ -e $O/t0 ] && exit 0
mkdir -p $O/home
JWT=$(cat /tmp/ssn/16/service_role.jwt)
node $H/fwd.mjs 58116 $O/rpc-stats.json & FPID=$!
node $H/restproxy.mjs 58117 58016 > $O/ssig-http.jsonl 2>&1 & PPID2=$!
sleep 1
date -u +%FT%TZ > $O/t0
( cd "$WT" && exec env -i PATH=/opt/homebrew/bin:/usr/bin:/bin HOME=$O/home NODE_ENV=development NETWORK=devnet \
    PROGRAM_ID=5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe \
    ALL_PROGRAM_IDS=5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe,6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM \
    SUPABASE_URL=http://127.0.0.1:58117 SUPABASE_KEY=$JWT SUPABASE_SERVICE_ROLE_KEY=$JWT \
    RPC_URL=http://127.0.0.1:58116 HELIUS_WEBHOOK_SECRET=Ssn-Dummy-Secret-20261212-NotReal INDEXER_PORT=58118 \
    node dist/index.js ) > $O/indexer.log 2>&1 & IPID=$!
echo "indexer $IPID fwd $FPID proxy $PPID2" > $O/pids
T=0; while [ $T -lt $SECS ] && kill -0 $IPID 2>/dev/null; do sleep 5; T=$((T+5)); done
kill -INT $IPID 2>/dev/null; for i in $(seq 1 20); do kill -0 $IPID 2>/dev/null || break; sleep 1; done; kill -9 $IPID 2>/dev/null
sleep 11; kill $FPID $PPID2 2>/dev/null
date -u +%FT%TZ > $O/t1
echo "run done after ${T}s" > $O/done
