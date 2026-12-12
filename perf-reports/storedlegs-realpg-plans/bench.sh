#!/bin/bash
# bench.sh <label> [cases...]   (cluster from setup.sh + seed.sql + inputs.sql running)
# warm : one session (= one pooled PostgREST connection), PREPARE, 1 untimed EXECUTE, then 20 timed
#        EXPLAIN (ANALYZE, BUFFERS) EXECUTE with the SAME input (plan_cache_mode auto: generic after 5).
# cold : 20 rounds; each round restarts the postmaster (empty shared_buffers; the OS page cache is NOT
#        purged: no sudo) and runs every case once, in order, in a fresh session with that round's input
#        (inputs differ per round where the data allows: first touch of those rows).
set -uo pipefail
H=$(cd "$(dirname "$0")" && pwd)
LABEL=${1:?label}; shift
CASES=${*:-R1p1 R1p2 R1Sp1 R1Sp2 R1Sp3 R2p1 R2p2 R2Sp1 R3med R3hot R3whale_p1 R3whale_p100}
O="$H/out/$LABEL"; mkdir -p "$O"
P=("$H/psql.sh" -v ON_ERROR_STOP=1)
D=/tmp/idx-slrp-1212; PORT=55721; BIN=/opt/homebrew/opt/postgresql@16/bin
stmt() { case $1 in R1p1|R1Sp1) echo q_p1;; R1p2|R1Sp2|R1Sp3) echo q_pn;; R2p1|R2Sp1) echo q_in_p1;; R2p2) echo q_in_pn;; R3*) echo q_pos;; esac; }
nin() { "${P[@]}" -Atc "select count(*) from bench_inputs where rcase='$1'" < /dev/null; }
arg() { "${P[@]}" -Atc "select args from bench_inputs where rcase='$1' and i=$2" < /dev/null; }
restart() {
  launchctl remove idx-slrp-pg
  for _ in $(seq 1 100); do [ -f "$D/data/postmaster.pid" ] || break; sleep 0.1; done
  launchctl submit -l idx-slrp-pg -- "$H/pg-start.sh" "$D" "$PORT"
  for _ in $(seq 1 100); do "$BIN/pg_isready" -h "$D" -p $PORT -q && break; sleep 0.1; done
  # PREWARM=<index>: load that index into shared_buffers after the restart (pg_prewarm), as a resident index would be
  [ -n "${PREWARM:-}" ] && "${P[@]}" -qAtc "select pg_prewarm('$PREWARM')" < /dev/null > /dev/null
}
EX="EXPLAIN (ANALYZE, BUFFERS, SETTINGS)"
# ---- warm (SKIPWARM=1 skips)
for c in $([ -n "${SKIPWARM:-}" ] || echo $CASES); do
  s=$(stmt "$c"); a=$(arg "$c" 0)
  args=(-f "$H/queries.sql" -c "EXECUTE $s($a)")
  for r in $(seq 1 20); do args+=(-c "SELECT '== run $r'" -c "$EX EXECUTE $s($a)"); done
  "${P[@]}" -q "${args[@]}" > "$O/warm-$c.txt" 2>&1 < /dev/null
done
# ---- cold
for c in $CASES; do : > "$O/cold-$c.txt"; done
for r in $(seq 1 20); do
  restart
  for c in $CASES; do
    s=$(stmt "$c"); n=$(nin "$c"); i=$(( r % n )); a=$(arg "$c" $i)
    { echo "== run $r input $i"; "${P[@]}" -q -f "$H/queries.sql" -c "$EX EXECUTE $s($a)" 2>&1 < /dev/null; } >> "$O/cold-$c.txt"
  done
done
echo "done $LABEL"
