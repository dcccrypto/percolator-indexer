#!/bin/bash
# bash bench/data-path/run-load.sh <label> <db> <port> "<serve extra args>"  -> results/<label>.jsonl   (one server at a time, killed by PID)
# 1 reader first for every route; 50 and 500 readers only for routes whose 1-reader median is under 100 ms (a slower route is scaled by arithmetic: readers x median).
set -u
LABEL=$1; DB=$2; PORT=$3; EXTRA=${4:-}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); RES=${RESULTS:-$HOME/leanmig/lanes/data-path-1224/results}; mkdir -p "$RES"; OUT=$RES/$LABEL.jsonl; : > "$OUT"
cd "$ROOT"
npx tsx bench/data-path/serve.ts "$DB" "$PORT" $EXTRA > "$RES/$LABEL.server.log" 2>&1 &
SP=$!
for i in $(seq 1 60); do grep -q listening "$RES/$LABEL.server.log" && break; sleep 0.5; done
node bench/data-path/load.mjs "http://127.0.0.1:$PORT" "$DB.meta.json" 1 4 > "$RES/$LABEL.r1.json"
cat "$RES/$LABEL.r1.json" >> "$OUT"
FAST=$(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(" ".join(k for k,v in d.items() if v["p50"] is not None and v["p50"]<100))' "$RES/$LABEL.r1.json")
python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(json.dumps({"scaled_by_arithmetic":{k:{"readers":R,"expected_wait_ms":round(R*v["p50"])} for k,v in d.items() if v["p50"] is None or v["p50"]>=100 for R in (50,500)}}))' "$RES/$LABEL.r1.json" >> "$OUT"
for R in 50 500; do node bench/data-path/load.mjs "http://127.0.0.1:$PORT" "$DB.meta.json" $R 3 $FAST >> "$OUT"; done
kill -TERM $SP; sleep 1; grep eventLoop "$RES/$LABEL.server.log" >> "$OUT"
kill -0 $SP 2>/dev/null && kill -9 $SP
echo done >> "$OUT"
