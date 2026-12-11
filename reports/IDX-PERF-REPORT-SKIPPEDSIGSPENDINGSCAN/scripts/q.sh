#!/bin/bash
# q.sh <psql args...>: psql 18 client against the scratch PG16 db sps on 127.0.0.1:59616 (never a hosted DB).
export LC_ALL=C
exec /opt/homebrew/opt/postgresql@18/bin/psql -X -q -h 127.0.0.1 -p 59616 -U postgres -d sps -v ON_ERROR_STOP=1 "$@"
