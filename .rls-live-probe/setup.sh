#!/bin/bash
# setup.sh <worktree> : scratch PG16 (own socket-only cluster) + every repo migration at the worktree HEAD,
# applied twice into two fresh DBs:
#   rls_supa  = Supabase-like stub WITH the hosted default ACL (ALL on new public tables/seqs/fns to anon,
#               authenticated, service_role) -> the model of the hosted project
#   rls_plain = same roles, NO default ACL (vanilla Postgres)
# then seeds one row per table and starts real PostgREST 16.6 on rls_supa (every request rolls back).
# Env: RLP_D (/tmp/idx-rlslive-20261210), RLP_PGPORT (55641), RLP_PRPORT (54641).
set -u
WT=${1:?worktree}
H=$(cd "$(dirname "$0")" && pwd)
PG=/opt/homebrew/opt/postgresql@16/bin
D=${RLP_D:-/tmp/idx-rlslive-20261210}
PORT=${RLP_PGPORT:-55641}
PRPORT=${RLP_PRPORT:-54641}
export LC_ALL=en_US.UTF-8   # pg_ctl dies "postmaster became multithreaded" with the default locale here
mkdir -p "$D"

if [ ! -f "$D/data/PG_VERSION" ]; then
  "$PG/initdb" -D "$D/data" -U postgres --auth=trust --encoding=UTF8 --locale=en_US.UTF-8 >"$D/initdb.log" 2>&1 || { cat "$D/initdb.log"; exit 1; }
fi
if ! "$PG/pg_ctl" -D "$D/data" status >/dev/null 2>&1; then
  "$PG/pg_ctl" -D "$D/data" -l "$D/pg.log" -w -o "-p $PORT -k $D -c listen_addresses=''" start >/dev/null || { tail -20 "$D/pg.log"; exit 1; }
fi
# stop our own PostgREST first (it holds connections to rls_supa)
if [ -f "$D/prest.pid" ] && kill -0 "$(cat "$D/prest.pid")" 2>/dev/null; then kill "$(cat "$D/prest.pid")"; sleep 1; fi

rm -rf "$D/repo"; mkdir -p "$D/repo"
git -C "$WT" archive HEAD supabase/migrations migrations | tar -x -C "$D/repo"
git -C "$WT" rev-parse HEAD >"$D/repo/HEAD"
FILES=$(ls "$D"/repo/supabase/migrations/*.sql | sort; ls "$D"/repo/migrations/*.sql | sort)

for MODE in supa plain; do
  DB=rls_$MODE
  "$PG/psql" -h "$D" -p "$PORT" -U postgres -d postgres -X -q -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" -c "CREATE DATABASE $DB" || exit 1
  mkdir -p "$D/apply-$MODE"
  # psql does not re-lex an interpolated "--" as a comment, so plain mode deletes the default-ACL lines instead
  if [ $MODE = supa ]; then sed 's/^:DEFAULTS_ON //' "$H/supabase_stub.sql"; else sed '/^:DEFAULTS_ON /d' "$H/supabase_stub.sql"; fi >"$D/stub-$MODE.sql"
  "$PG/psql" -h "$D" -p "$PORT" -U postgres -d $DB -X -q -v ON_ERROR_STOP=1 -v DBNAME=$DB \
    -f "$D/stub-$MODE.sql" >"$D/apply-$MODE/_stub.log" 2>&1 || { echo "stub ERROR"; cat "$D/apply-$MODE/_stub.log"; exit 1; }
  n=0; fails=0
  for f in $FILES; do
    b=$(basename "$f"); n=$((n+1))
    TX=--single-transaction; grep -q CONCURRENTLY "$f" && TX=
    if ! "$PG/psql" -h "$D" -p "$PORT" -U postgres -d $DB -X -q -v ON_ERROR_STOP=1 $TX -f "$f" >"$D/apply-$MODE/$b.log" 2>&1; then
      echo "MIGRATION ERROR [$MODE] $b: $(grep -m3 -E 'ERROR|LINE' "$D/apply-$MODE/$b.log" | tr '\n' ' ')"; fails=$((fails+1))
    fi
  done
  echo "[$MODE] applied $n migration files ($(ls "$D"/repo/supabase/migrations/*.sql | wc -l | tr -d ' ') supabase/migrations + $(ls "$D"/repo/migrations/*.sql | wc -l | tr -d ' ') migrations/) at $(cat "$D/repo/HEAD"), $fails failure(s)"
  [ $fails -eq 0 ] || exit 1
  "$PG/psql" -h "$D" -p "$PORT" -U postgres -d $DB -X -q -v ON_ERROR_STOP=1 -f "$H/seed.sql" || { echo "seed ERROR [$MODE]"; exit 1; }
done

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
  export PGRST_DB_URI="postgres://authenticator@/rls_supa?host=$D&port=$PORT"
  export PGRST_DB_SCHEMAS=public PGRST_DB_ANON_ROLE=anon PGRST_SERVER_HOST=127.0.0.1 PGRST_SERVER_PORT=$PRPORT
  export PGRST_DB_POOL=4 PGRST_LOG_LEVEL=error PGRST_DB_MAX_ROWS=1000 PGRST_DB_TX_END=rollback
  PGRST_JWT_SECRET="$(cat "$D/jwt.secret")" nohup "$PR_BIN" >"$D/prest.log" 2>&1 &
  echo $! >"$D/prest.pid"
)
for i in $(seq 1 60); do curl -s -o /dev/null "http://127.0.0.1:$PRPORT/" && break; sleep 1; done
curl -s -o /dev/null -w "postgrest root HTTP %{http_code}\n" "http://127.0.0.1:$PRPORT/"
"$PR_BIN" --version 2>/dev/null | head -1
