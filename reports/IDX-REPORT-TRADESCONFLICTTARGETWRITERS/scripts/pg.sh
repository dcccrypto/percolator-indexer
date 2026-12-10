#!/bin/bash
# pg.sh start|stop|prest-start|prest-stop
# Throwaway PG16 (Homebrew) on 127.0.0.1:$TCTW_PGPORT under $TCTW_D, trust auth, never a hosted DB,
# plus local PostgREST 16.6 (bottle binary $TCTW_PREST) on 127.0.0.1:$TCTW_PRPORT.
set -euo pipefail
CMD=$1
D=${TCTW_D:-/tmp/tctw}; PORT=${TCTW_PGPORT:-55716}; PPORT=${TCTW_PRPORT:-54916}; DB=${TCTW_DB:-tctw}
PREST=${TCTW_PREST:-/tmp/idx-tnw-20261209/prest/postgrest/16.6/bin/postgrest}
B=/opt/homebrew/opt/postgresql@16/bin
H=$(cd "$(dirname "$0")" && pwd)
mkdir -p $D
case "$CMD" in
  start)
    [ -d $D/data ] || LC_ALL=C $B/initdb -D $D/data -U postgres -A trust --no-sync >/dev/null
    LC_ALL=en_US.UTF-8 $B/pg_ctl -D $D/data -l $D/pg.log -o "-p $PORT -k $D -c listen_addresses=127.0.0.1" -w start >/dev/null
    echo "pg16 up on 127.0.0.1:$PORT" ;;
  stop) $B/pg_ctl -D $D/data -m fast -w stop >/dev/null ;;
  prest-start)
    node $H/mkjwt.mjs $D
    PGRST_DB_URI="postgres://authenticator@127.0.0.1:$PORT/$DB" PGRST_DB_SCHEMAS=public PGRST_DB_ANON_ROLE=anon \
    PGRST_JWT_SECRET="$(cat $D/jwt.secret)" PGRST_SERVER_HOST=127.0.0.1 PGRST_SERVER_PORT=$PPORT PGRST_DB_POOL=4 PGRST_LOG_LEVEL=error \
      nohup $PREST > $D/prest.log 2>&1 &
    echo $! > $D/prest.pid
    for i in $(seq 1 30); do curl -s -o /dev/null http://127.0.0.1:$PPORT/ && break; sleep 0.5; done
    echo "prest $($PREST --version 2>&1 | head -1) pid $(cat $D/prest.pid) on $PPORT" ;;
  prest-stop) kill "$(cat $D/prest.pid)" ;;
esac
