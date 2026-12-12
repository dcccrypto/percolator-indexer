#!/bin/bash
# pg.sh start|stop — private scratch PG16 cluster (socket dir /tmp/dkl/pg, port 55621). Never a hosted DB.
set -euo pipefail
export LC_ALL=C
B=/opt/homebrew/opt/postgresql@16/bin
D=/tmp/dkl/pg
case "$1" in
  start)
    [ -d $D/data ] || $B/initdb -D $D/data -U postgres -A trust >/dev/null
    $B/pg_ctl -D $D/data -l $D/pg.log -o "-p 55621 -k $D -c listen_addresses=''" -w start ;;
  stop) $B/pg_ctl -D $D/data -m fast -w stop ;;
esac
