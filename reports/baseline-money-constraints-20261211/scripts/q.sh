#!/bin/bash
# psql against the scratch cluster; extra args passed through.
exec /opt/homebrew/opt/postgresql@16/bin/psql -h /tmp/idx-bmc-20261211 -p 55761 -U postgres -X -d bmc "$@"
