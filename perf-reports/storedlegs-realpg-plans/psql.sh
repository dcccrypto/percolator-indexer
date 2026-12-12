#!/bin/bash
exec /opt/homebrew/opt/postgresql@16/bin/psql -h /tmp/idx-slrp-1212 -p 55721 -U postgres -X -d slrp "$@"
