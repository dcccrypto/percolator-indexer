#!/bin/bash
# usage: pg.sh start|stop|psql [args]   — scratch PG16 on a /tmp unix socket only (no TCP).
HERE=$(cd "$(dirname "$0")" && pwd); . "$HERE/env.sh"
case $1 in
  start)
    [ -d "$D/pgdata" ] || LC_ALL=en_US.UTF-8 "$PG/initdb" -D "$D/pgdata" -U postgres -A trust >/dev/null
    LC_ALL=en_US.UTF-8 "$PG/pg_ctl" -D "$D/pgdata" -l "$D/pg.log" -w \
      -o "-p $PGPORT_S -k $D -c listen_addresses='' -c max_connections=100 -c fsync=off" start ;;
  stop) "$PG/pg_ctl" -D "$D/pgdata" -m fast -w stop ;;
  psql) shift; exec "$PG/psql" -h "$D" -p "$PGPORT_S" -U postgres -X -q "$@" ;;
esac
