#!/bin/bash
# pg.sh start|stop|prest-start|prest-stop <ver> [db]
# Throwaway Postgres per major version, TCP 127.0.0.1 only, trust auth, data under /tmp/ssr/<ver>. Never a hosted DB.
#   16: Homebrew postgresql@16.   15: relocated Homebrew bottle at /tmp/tdn/Cellar/postgresql@15/15.20
#   (see ~/agent-worker/reports/IDX-REPORT-TRADESDEDUPNULLSREALPG/scripts/relocate-pg15-bottle.sh).
# PG port 556<ver>; PostgREST 16.6 (local binary) on 127.0.0.1:548<ver>.
set -euo pipefail
export LC_ALL=C
CMD=$1; V=$2; DB=${3:-ssg}
D=/tmp/ssgap/$V; mkdir -p $D
PORT=577$V; PPORT=579$V
H=$(cd "$(dirname "$0")" && pwd)
bin() { if [ $V = 15 ]; then echo /tmp/tdn/Cellar/postgresql@15/15.20/bin; else echo /opt/homebrew/opt/postgresql@$V/bin; fi; }
case "$CMD" in
  start)
    B=$(bin)
    [ -d $D/data ] || $B/initdb -D $D/data -U postgres -A trust --no-sync >/dev/null
    $B/pg_ctl -D $D/data -l $D/pg.log -o "-p $PORT -k $D -c listen_addresses=127.0.0.1" -w start >/dev/null
    echo "pg$V up on 127.0.0.1:$PORT ($($B/postgres --version))" ;;
  stop) $(bin)/pg_ctl -D $D/data -m fast -w stop >/dev/null ;;
  prest-start)
    node $H/mkjwt.mjs $D
    PGRST_DB_URI="postgres://authenticator@127.0.0.1:$PORT/$DB" PGRST_DB_SCHEMAS=public PGRST_DB_ANON_ROLE=anon \
    PGRST_JWT_SECRET="$(cat $D/jwt.secret)" PGRST_SERVER_HOST=127.0.0.1 PGRST_SERVER_PORT=$PPORT PGRST_DB_POOL=8 PGRST_LOG_LEVEL=error \
      nohup /tmp/ssr/prest/postgrest/16.6/bin/postgrest > $D/prest.log 2>&1 &
    echo $! > $D/prest.pid
    for i in $(seq 1 30); do curl -s -o /dev/null http://127.0.0.1:$PPORT/ && break; sleep 0.5; done
    echo "prest pid $(cat $D/prest.pid) on $PPORT" ;;
  prest-stop) kill "$(cat $D/prest.pid)" ;;
esac
