#!/bin/bash
# usage: prest.sh  — local PostgREST 16.6 over the scratch PG16 socket. Local-only JWT secret ($D/jwt.secret, mkjwt.mjs).
# Pool 10, like a Supabase nano instance.
HERE=$(cd "$(dirname "$0")" && pwd); . "$HERE/env.sh"
export PGRST_DB_URI="postgres://authenticator@/$DB?host=$D&port=$PGPORT_S"
export PGRST_DB_SCHEMAS="public"
export PGRST_DB_ANON_ROLE="anon"
export PGRST_JWT_SECRET="$(cat $D/jwt.secret)"
export PGRST_SERVER_HOST="127.0.0.1"
export PGRST_SERVER_PORT="$PREST_PORT"
export PGRST_DB_POOL="10"
export PGRST_LOG_LEVEL="${PGRST_LOG_LEVEL:-error}"
exec "$PREST_BIN"
