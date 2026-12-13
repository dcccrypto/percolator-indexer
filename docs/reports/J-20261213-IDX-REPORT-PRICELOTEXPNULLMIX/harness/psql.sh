#!/bin/bash
exec /opt/homebrew/opt/postgresql@16/bin/psql -h /tmp/idx-plxmix-20261213 -p 55561 -U postgres -X -d plx "$@"
