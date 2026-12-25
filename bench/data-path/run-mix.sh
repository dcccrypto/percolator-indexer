#!/bin/bash
# bash bench/data-path/run-mix.sh <label> <db> <port> "<serve extra>" <readers> <seconds> <think_ms>
set -u
LABEL=$1; DB=$2; PORT=$3; EXTRA=$4; R=$5; S=$6; T=$7
ROOT=$(cd "$(dirname "$0")/../.." && pwd); RES=${RESULTS:-$HOME/leanmig/lanes/data-path-1224/results}; OUT=$RES/$LABEL.mix.json; : > "$OUT"
cd "$ROOT"
npx tsx bench/data-path/serve.ts "$DB" "$PORT" $EXTRA > "$RES/$LABEL.mix.server.log" 2>&1 &
SP=$!
for i in $(seq 1 120); do grep -q listening "$RES/$LABEL.mix.server.log" && break; sleep 0.5; done
node bench/data-path/mix.mjs "http://127.0.0.1:$PORT" "$DB.meta.json" $R $S $T >> "$OUT"
kill -TERM $SP; sleep 2; grep eventLoop "$RES/$LABEL.mix.server.log" >> "$OUT"; kill -0 $SP 2>/dev/null && kill -9 $SP
echo done >> "$OUT"
