#!/bin/bash
# pg.sh up <worktree>   : fresh PG16 cluster on unix socket, supabase stub, apply every supabase/migrations/*.sql in order (one tx each)
# pg.sh psql [args]     : psql into the scratch db
# pg.sh down            : stop the cluster
set -uo pipefail
export LC_ALL=C
BIN=/opt/homebrew/opt/postgresql@16/bin; PORT=55761; D=/tmp/idx-oct-20261211
H=$(cd "$(dirname "$0")/.." && pwd); O=$H/out
PSQL=("$BIN/psql" -h "$D" -p $PORT -U postgres -X)
case $1 in
  up)
    WT=$2
    [ -f "$D/data/postmaster.pid" ] && "$BIN/pg_ctl" -D "$D/data" -m fast stop >/dev/null 2>&1
    rm -rf "$D"; mkdir -p "$D" "$O"
    "$BIN/initdb" -D "$D/data" -U postgres --auth=trust -E UTF8 --locale=C > "$O/initdb.log" 2>&1 || { echo initdb failed; exit 1; }
    "$BIN/pg_ctl" -D "$D/data" -l "$D/pg.log" -o "-p $PORT -k $D -c listen_addresses='' -c wal_level=logical -c fsync=off" -w start > /dev/null 2>&1 || { echo start failed; exit 1; }
    "${PSQL[@]}" -d postgres -Atc "select version()" > "$O/version.txt"
    "${PSQL[@]}" -d postgres -q -c "CREATE DATABASE oct" || exit 1
    "${PSQL[@]}" -d oct -q -v ON_ERROR_STOP=1 -v DBNAME=oct -f "$H/scripts/stub.sql" > "$O/stub.log" 2>&1 || { echo stub failed; exit 1; }
    printf 'file\trc\n' > "$O/apply.tsv"
    for f in "$WT"/supabase/migrations/*.sql; do
      "${PSQL[@]}" -d oct -1 -v ON_ERROR_STOP=1 -f "$f" > "$O/apply-$(basename "$f").log" 2>&1; rc=$?
      printf '%s\t%s\n' "$(basename "$f")" "$rc" >> "$O/apply.tsv"
    done
    (cd "$WT" && git rev-parse HEAD) > "$O/base_sha.txt"
    cat "$O/apply.tsv";;
  psql) shift; "${PSQL[@]}" -d oct "$@";;
  down) "$BIN/pg_ctl" -D "$D/data" -m fast stop;;
esac
