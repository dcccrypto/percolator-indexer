#!/bin/bash
# psql into the scratch DB; extra args pass through.
exec /opt/homebrew/opt/postgresql@16/bin/psql -h /tmp/idx-lvek-20261212 -p 55771 -U postgres -X -d lvek "$@"
