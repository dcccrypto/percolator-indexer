#!/bin/bash
# Throw-away PG16 cluster + every supabase/migrations file (one psql -1 transaction each, as the CLI).
#   setup.sh <repo_root>      -> cluster at /tmp/idx-lvqp-1213/data, socket dir /tmp/idx-lvqp-1213, port 55671, db lvqp
set -euo pipefail
export LC_ALL=C
REPO=$(cd "${1:-.}" && pwd)
H=$(cd "$(dirname "$0")" && pwd)
BIN=/opt/homebrew/opt/postgresql@${PGV:-16}/bin
D=${LVQP_D:-/tmp/idx-lvqp-1213}; PORT=${LVQP_PORT:-55671}
[ -f "$D/data/postmaster.pid" ] && "$BIN/pg_ctl" -D "$D/data" -m fast stop || true
rm -rf "$D"; mkdir -p "$D"
"$BIN/initdb" -D "$D/data" -U postgres --auth=trust -E UTF8 --locale=C > "$D/initdb.log"
# Stock-ish settings; only fsync off (seed speed; does not change plans or read timings of warm data).
"$BIN/pg_ctl" -D "$D/data" -l "$D/pg.log" -o "-p $PORT -k $D -c listen_addresses='' -c fsync=off -c shared_buffers=256MB -c max_wal_size=4GB" -w start
PSQL=("$BIN/psql" -h "$D" -p $PORT -U postgres -X -q)
"${PSQL[@]}" -d postgres -c "CREATE DATABASE lvqp"
"${PSQL[@]}" -d lvqp -v ON_ERROR_STOP=1 -v DBNAME=lvqp -f "$H/stub.sql"
for f in "$REPO"/supabase/migrations/*.sql; do
  "${PSQL[@]}" -d lvqp -1 -v ON_ERROR_STOP=1 -f "$f" > "$D/mig-$(basename "$f").log" 2>&1 || { echo "FAIL $f"; cat "$D/mig-$(basename "$f").log"; exit 1; }
done
echo "migrations applied: $(ls "$REPO"/supabase/migrations/*.sql | wc -l)"
"${PSQL[@]}" -d lvqp -Atc "select indexname||' : '||indexdef from pg_indexes where tablename like 'lp_vault%' order by 1"
