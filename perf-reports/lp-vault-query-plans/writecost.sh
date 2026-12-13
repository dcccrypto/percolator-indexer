#!/bin/bash
# Write rate with and without an index, interleaved rounds (host load is noisy: 30-50 on this Mac mini).
#   writecost.sh <outfile> <pgbench-script> <rounds> <label1> '<apply1>' '<revert1>' [<label2> '<apply2>' '<revert2>' ...]
# Each variant: apply DDL, CHECKPOINT, pgbench -n -c1 -T20 (one serial writer, like the indexer), revert DDL.
# Label "base" with empty DDL = the schema as migrated.
set -uo pipefail
export LC_ALL=C
H=$(cd "$(dirname "$0")" && pwd)
OUT=$1; SCRIPT=$2; ROUNDS=$3; shift 3
BIN=/opt/homebrew/opt/postgresql@${PGV:-16}/bin
D=${LVQP_D:-/tmp/idx-lvqp-1213}; PORT=${LVQP_PORT:-55671}
P() { "$H/psqlw" -v ON_ERROR_STOP=1 -q "$@" < /dev/null; }
printf 'round\tlabel\ttps\tlat_ms\n' > "$OUT"
for ((r=1; r<=ROUNDS; r++)); do
  args=("$@")
  for ((i=0; i<${#args[@]}; i+=3)); do
    L=${args[i]}; A=${args[i+1]}; R=${args[i+2]}
    [ -n "$A" ] && P -c "$A"
    P -c "CHECKPOINT"
    res=$("$BIN/pgbench" -h "$D" -p "$PORT" -U postgres -n -c 1 -j 1 -T 20 -f "$H/$SCRIPT" lvqp 2>&1)
    tps=$(echo "$res" | grep -o 'tps = [0-9.]*' | awk '{print $3}')
    lat=$(echo "$res" | grep -o 'latency average = [0-9.]*' | awk '{print $4}')
    [ -z "$tps" ] && echo "$res" | tail -5
    printf '%s\t%s\t%s\t%s\n' "$r" "$L" "$tps" "$lat" | tee -a "$OUT"
    [ -n "$R" ] && P -c "$R"
  done
done
