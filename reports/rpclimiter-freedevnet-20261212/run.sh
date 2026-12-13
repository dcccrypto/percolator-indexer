#!/bin/bash
# Sequential runs (same IP, so never in parallel). Logs whether the other job's devnet fetcher (pid $1) is alive.
cd "$(dirname "$0")"
OTHER="$1"
export NETWORK=devnet PROGRAM_ID=5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe
( while true; do if ps -p "$OTHER" >/dev/null 2>&1; then a=1; else a=0; fi; echo "$(date +%s) $a" >> out/other-alive.log; sleep 10; done ) &
SAMP=$!
echo "$SAMP" > out/sampler.pid
for spec in "r1x 125 600 300" "r2x 62 600 300" "r05x 250 600 300" "jump1x 125 180 - 60:+60000,120:-60000"; do
  set -- $spec
  echo "$(date +%s) start $1" >> out/runs.log
  ./node_modules/.bin/tsx run.mts "$@" > "out/$1.log" 2>&1
  echo "$(date +%s) end $1 rc=$?" >> out/runs.log
done
kill "$SAMP"
echo done >> out/runs.log
