#!/bin/bash
# Throw-away PG16 cluster (local, socket + 127.0.0.1) + every supabase/migrations file at the worktree HEAD,
# one psql -1 transaction each, as the Supabase CLI does. Never points at a hosted DB.
#   setup.sh <worktree>   -> /tmp/idx-slrp-1212 port 55721 db slrp
set -euo pipefail
WT=$(cd "${1:?worktree}" && pwd)
H=$(cd "$(dirname "$0")" && pwd)
BIN=/opt/homebrew/opt/postgresql@16/bin
D=/tmp/idx-slrp-1212; PORT=55721; DB=slrp
export LC_ALL=en_US.UTF-8
launchctl remove idx-slrp-pg 2>/dev/null || true
for i in $(seq 1 20); do [ -f "$D/data/postmaster.pid" ] || break; sleep 0.5; done
rm -rf "$D"; mkdir -p "$D/repo"
"$BIN/initdb" -D "$D/data" -U postgres --auth=trust -E UTF8 --locale=C > "$D/initdb.log"
launchctl submit -l idx-slrp-pg -- "$H/pg-start.sh" "$D" "$PORT"
for i in $(seq 1 60); do "$BIN/pg_isready" -h "$D" -p $PORT -q && break; sleep 0.5; done
git -C "$WT" archive HEAD supabase/migrations | tar -x -C "$D/repo"
git -C "$WT" rev-parse HEAD > "$D/repo/HEAD"
PSQL=("$BIN/psql" -h "$D" -p $PORT -U postgres -X -q)
"${PSQL[@]}" -d postgres -c "CREATE DATABASE $DB"
"${PSQL[@]}" -d $DB -v ON_ERROR_STOP=1 -v DBNAME=$DB -f "$H/stub.sql"
n=0
for f in "$D"/repo/supabase/migrations/*.sql; do
  n=$((n+1))
  "${PSQL[@]}" -d $DB -1 -v ON_ERROR_STOP=1 -f "$f" > "$D/mig-$(basename "$f").log" 2>&1 || { echo "FAIL $f"; cat "$D/mig-$(basename "$f").log"; exit 1; }
done
echo "migrations applied: $n at $(cat "$D/repo/HEAD")"
"${PSQL[@]}" -d $DB -Atc "select indexname||' : '||indexdef from pg_indexes where tablename='trades' order by 1"
