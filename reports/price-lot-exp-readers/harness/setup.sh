#!/bin/bash
# setup.sh <indexer worktree> : scratch PG16 (own socket + 127.0.0.1 cluster) with the Supabase role stub
# (hosted default ACL ON), every supabase/migrations/*.sql + migrations/*.sql at the worktree HEAD
# (sorted, one transaction per file unless CONCURRENTLY, ON_ERROR_STOP), then real PostgREST 16.6 on it.
# Writes ../logs/migrate.tsv. Env: PLE_D (/tmp/idx-ple-20261210), PLE_PGPORT (55652), PLE_PRPORT (54652).
set -u
WT=${1:?indexer worktree}
H=$(cd "$(dirname "$0")" && pwd)
L=$H/../logs
PG=/opt/homebrew/opt/postgresql@16/bin
D=${PLE_D:-/tmp/idx-ple-20261210}
PORT=${PLE_PGPORT:-55652}
PRPORT=${PLE_PRPORT:-54652}
export LC_ALL=en_US.UTF-8
mkdir -p "$D" "$L"
if [ ! -f "$D/data/PG_VERSION" ]; then
  "$PG/initdb" -D "$D/data" -U postgres --auth=trust --encoding=UTF8 --locale=en_US.UTF-8 >"$D/initdb.log" 2>&1 || { cat "$D/initdb.log"; exit 1; }
fi
if ! "$PG/pg_ctl" -D "$D/data" status >/dev/null 2>&1; then
  "$PG/pg_ctl" -D "$D/data" -l "$D/pg.log" -w -o "-p $PORT -k $D -c listen_addresses=127.0.0.1 -c fsync=off" start >/dev/null || { tail -20 "$D/pg.log"; exit 1; }
fi
if [ -f "$D/prest.pid" ] && kill -0 "$(cat "$D/prest.pid")" 2>/dev/null; then kill "$(cat "$D/prest.pid")"; sleep 1; fi

rm -rf "$D/repo"; mkdir -p "$D/repo"
git -C "$WT" archive HEAD supabase/migrations migrations | tar -x -C "$D/repo"
git -C "$WT" rev-parse HEAD >"$D/repo/HEAD"
PSQL=("$PG/psql" -h "$D" -p "$PORT" -U postgres -X -q)
"${PSQL[@]}" -d postgres -c "DROP DATABASE IF EXISTS plx WITH (FORCE)" -c "CREATE DATABASE plx" || exit 1
sed 's/^:DEFAULTS_ON //' "$H/supabase_stub.sql" >"$D/stub.sql"
"${PSQL[@]}" -d plx -v ON_ERROR_STOP=1 -v DBNAME=plx -f "$D/stub.sql" >"$L/stub.log" 2>&1 || { echo "stub ERROR"; cat "$L/stub.log"; exit 1; }
mkdir -p "$L/mig"; printf 'file\trc\terror\n' >"$L/migrate.tsv"
n=0; fails=0
for f in $(ls "$D"/repo/supabase/migrations/*.sql | sort) $(ls "$D"/repo/migrations/*.sql | sort); do
  b=$(basename "$f"); n=$((n+1))
  TX=--single-transaction; grep -q CONCURRENTLY "$f" && TX=
  "${PSQL[@]}" -d plx -v ON_ERROR_STOP=1 $TX -f "$f" >"$L/mig/$b.log" 2>&1; rc=$?
  err=""; [ $rc -ne 0 ] && { err=$(grep -m1 'ERROR' "$L/mig/$b.log" | tr '\t' ' '); fails=$((fails+1)); }
  printf '%s\t%s\t%s\n' "$b" "$rc" "$err" >>"$L/migrate.tsv"
done
echo "migrations applied: $n files ($(ls "$D"/repo/supabase/migrations/*.sql | wc -l | tr -d ' ') supabase/migrations + $(ls "$D"/repo/migrations/*.sql | wc -l | tr -d ' ') migrations/) at $(cat "$D/repo/HEAD"), $fails failed"
"$PG/psql" -h "$D" -p "$PORT" -U postgres -X -d plx -Atc "select version()" | cut -c1-40
"$PG/psql" -h "$D" -p "$PORT" -U postgres -X -d plx -Atc "select column_name||' '||data_type||' nullable='||is_nullable||' default='||coalesce(column_default,'none') from information_schema.columns where table_name='trades' and column_name in ('price','size','price_lot_exp') order by 1"

PR_BIN="$D/prest/postgrest/16.6/bin/postgrest"
if [ ! -x "$PR_BIN" ]; then
  mkdir -p "$D/prest"
  tar -xzf "$(ls ~/Library/Caches/Homebrew/downloads/*postgrest--16.6*.tar.gz | head -1)" -C "$D/prest"
  for lib in $(otool -L "$PR_BIN" | awk '/@@HOMEBREW_PREFIX@@/{print $1}'); do
    install_name_tool -change "$lib" "${lib/@@HOMEBREW_PREFIX@@//opt/homebrew}" "$PR_BIN"
  done
  codesign -f -s - "$PR_BIN" >/dev/null 2>&1
fi
node "$H/mkjwt.mjs" "$D"
(
  export PGRST_DB_URI="postgres://authenticator@/plx?host=$D&port=$PORT"
  export PGRST_DB_SCHEMAS=public PGRST_DB_ANON_ROLE=anon PGRST_SERVER_HOST=127.0.0.1 PGRST_SERVER_PORT=$PRPORT
  export PGRST_DB_POOL=4 PGRST_LOG_LEVEL=error PGRST_DB_MAX_ROWS=1000
  PGRST_JWT_SECRET="$(cat "$D/jwt.secret")" nohup "$PR_BIN" >"$D/prest.log" 2>&1 &
  echo $! >"$D/prest.pid"
)
for i in $(seq 1 60); do curl -s -o /dev/null "http://127.0.0.1:$PRPORT/" && break; sleep 1; done
curl -s -o /dev/null -w "postgrest root HTTP %{http_code}\n" "http://127.0.0.1:$PRPORT/"
"$PR_BIN" --version 2>/dev/null | head -1
