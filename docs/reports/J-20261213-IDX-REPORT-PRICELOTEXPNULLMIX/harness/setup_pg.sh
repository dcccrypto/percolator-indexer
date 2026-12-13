#!/bin/bash
# Scratch PG16 (127.0.0.1:55561 + socket) + Supabase role stub + every supabase/migrations/*.sql of
# percolator-indexer at <ref> (default fa49b0e). psql autocommit, ON_ERROR_STOP per file, continue past failures.
set -uo pipefail
export LC_ALL=en_US.UTF-8
REF=${1:-fa49b0e}
H=$(cd "$(dirname "$0")/.." && pwd)
REPO=/Users/khubair/agent-work/wt/J-20261213-IDX-REPORT-PRICELOTEXPNULLMIX
BIN=/opt/homebrew/opt/postgresql@16/bin
PORT=55561
D=/tmp/idx-plxmix-20261213
STUB=/Users/khubair/agent-worker/reports/idx-migrations-from-zero/scripts/stub.sql
"$BIN/pg_ctl" -D "$D/data" -m fast stop >/dev/null 2>&1
rm -rf "$D" "$H/mig-$REF"; mkdir -p "$D" "$H/mig-$REF" "$H/logs/mig"
git -C "$REPO" archive "$REF" supabase/migrations | tar -x -C "$H/mig-$REF" || exit 1
"$BIN/initdb" -D "$D/data" -U postgres --auth=trust -E UTF8 --locale=C > "$H/logs/initdb.log" 2>&1 || { echo initdb failed; exit 1; }
"$BIN/pg_ctl" -D "$D/data" -l "$D/pg.log" -o "-p $PORT -k $D -c listen_addresses='127.0.0.1' -c fsync=off" -w start > "$H/logs/pg_ctl.log" 2>&1 || { echo start failed; cat "$D/pg.log"; exit 1; }
PSQL=("$BIN/psql" -h "$D" -p $PORT -U postgres -X)
"${PSQL[@]}" -d postgres -qc "CREATE DATABASE plx" || exit 1
"${PSQL[@]}" -d plx -q -v DBNAME=plx -f "$STUB" > "$H/logs/stub.log" 2>&1 || { echo stub failed; cat "$H/logs/stub.log"; exit 1; }
"${PSQL[@]}" -d plx -Atc "select version()"
printf 'file\trc\terror\n' > "$H/logs/migrate.tsv"
n=0; bad=0
for f in "$H/mig-$REF"/supabase/migrations/*.sql; do
  b=$(basename "$f"); n=$((n+1))
  "${PSQL[@]}" -d plx -v ON_ERROR_STOP=1 -f "$f" > "$H/logs/mig/$b.log" 2>&1; rc=$?
  err=""; [ $rc -ne 0 ] && { err=$(grep -m1 'ERROR:' "$H/logs/mig/$b.log" | sed -E 's/.*ERROR: +//' | tr '\t' ' '); bad=$((bad+1)); }
  printf '%s\t%s\t%s\n' "$b" "$rc" "$err" >> "$H/logs/migrate.tsv"
done
echo "migrations applied: $n files, $bad failed"
"${PSQL[@]}" -d plx -Atc "select column_name||' '||data_type||' nullable='||is_nullable from information_schema.columns where table_name='trades' and column_name in ('price','size','price_lot_exp') order by 1"
echo "socket=$D port=$PORT db=plx"
