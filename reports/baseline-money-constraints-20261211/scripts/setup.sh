#!/bin/bash
# Scratch PG16 (temp initdb, unix socket only), apply all supabase/migrations in order, leave running.
#   setup.sh <migrations_dir>      -> prints the psql socket dir; stop with stop.sh
set -uo pipefail
export LC_ALL=C
MIG=$1
BIN=/opt/homebrew/opt/postgresql@16/bin; PORT=55761
H=$(cd "$(dirname "$0")/.." && pwd)
D=/tmp/idx-bmc-20261211
O=$H/out
"$BIN/pg_ctl" -D "$D/data" -m fast stop >/dev/null 2>&1
rm -rf "$D"; mkdir -p "$D" "$O/logs"
"$BIN/initdb" -D "$D/data" -U postgres --auth=trust -E UTF8 --locale=C > "$O/initdb.log" 2>&1 || { echo initdb failed; exit 1; }
"$BIN/pg_ctl" -D "$D/data" -l "$D/pg.log" -o "-p $PORT -k $D -c listen_addresses='' -c wal_level=logical -c fsync=off" -w start > "$O/pg_ctl.log" 2>&1 || { echo start failed; exit 1; }
PSQL=("$BIN/psql" -h "$D" -p $PORT -U postgres -X)
"${PSQL[@]}" -d postgres -Atc "select version()" > "$O/version.txt"
"${PSQL[@]}" -d postgres -q -c "CREATE DATABASE bmc" || exit 1
"${PSQL[@]}" -d bmc -q -v ON_ERROR_STOP=1 -v DBNAME=bmc -f "$H/scripts/stub.sql" > "$O/stub.log" 2>&1 || { echo stub failed; exit 1; }
: > "$O/apply.tsv"
for f in "$MIG"/*.sql; do
  b=$(basename "$f")
  "${PSQL[@]}" -d bmc -1 -v ON_ERROR_STOP=1 -f "$f" > "$O/logs/$b.log" 2>&1; rc=$?
  printf '%s\t%s\n' "$b" "$rc" >> "$O/apply.tsv"
done
echo "socket=$D port=$PORT"
