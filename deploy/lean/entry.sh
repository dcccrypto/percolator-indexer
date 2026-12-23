#!/bin/bash
# entry.sh [indexer | obs-selftest]: Lean indexer. Secrets are files, never printed (no `set -x`).
#   LEAN_RPC_URL_FILE  first line = keyed RPC url -> LEAN_RPC_URL; public endpoints stay as LEAN_RPC_FALLBACKS (same as the Mac launcher indexer-run.sh)
#   SENTRY_DSN_FILE    Sentry DSN file (first line); defaults to /run/secrets/sentry-dsn when that file exists. Error reporting is on only then. The DSN stays in the file:
#                      deploy/lean/obs/obs.mjs reads it inside the service process, it is never put in the environment.
#   LEAN_STACK_MANIFEST (public manifest, /config/stack-manifest.public.json), LEAN_DB (/data/lean.sqlite), INDEXER_PORT (8791), LEAN_CLUSTER (devnet default via the manifest)
# obs-selftest: sends one test event to Sentry with the same wiring and exits 0 (rc 3 when there is no DSN file). Use it to check a DSN from inside a task.
# Runs with a read-only root filesystem: it writes only under /data (SQLite file, WAL) and /tmp (mount both as volumes).
set -u
set +x
die() { echo "entry: $*" >&2; exit 2; }
ROLE=${1:-indexer}
case "$ROLE" in indexer|obs-selftest) ;; *) die "ROLE must be indexer or obs-selftest (got '$ROLE')" ;; esac
SECRETS_DIR=${SECRETS_DIR:-/run/secrets}
# Sentry: the DSN is a file. Only its PATH is exported; obs.mjs reads it in-process. A DSN given as an env value is dropped.
unset SENTRY_DSN SENTRY_AUTH_TOKEN
if [ -z "${SENTRY_DSN_FILE:-}" ] && [ -r "$SECRETS_DIR/sentry-dsn" ]; then export SENTRY_DSN_FILE="$SECRETS_DIR/sentry-dsn"; fi
if [ -n "${SENTRY_DSN_FILE:-}" ]; then
  [ -r "$SENTRY_DSN_FILE" ] || die "SENTRY_DSN_FILE $SENTRY_DSN_FILE is not readable"
  export OBS_COMPONENT=${OBS_COMPONENT:-$ROLE} OBS_ENV=${OBS_ENV:-$([ "${LEAN_CLUSTER:-devnet}" = devnet ] && echo devnet || echo mainnet)}
  # only the service process reports (not tsx wrappers)
  [ "$ROLE" = indexer ] && export OBS_ENTRY_MATCH=${OBS_ENTRY_MATCH:-'lean/service\.ts$'}
  export NODE_OPTIONS="${NODE_OPTIONS:+$NODE_OPTIONS }--import file:///app/deploy/lean/obs/obs.mjs"
fi
if [ "$ROLE" = obs-selftest ]; then
  [ -n "${SENTRY_DSN_FILE:-}" ] || { echo "entry: obs-selftest: no SENTRY_DSN_FILE and no $SECRETS_DIR/sentry-dsn" >&2; exit 3; }
  cd /app || die "no /app"
  exec node -e "console.error('obs-selftest: test event from ' + (process.env.OBS_COMPONENT||'?') + ' at ' + new Date().toISOString())"
fi
[ -r "${LEAN_STACK_MANIFEST:?}" ] || die "stack manifest $LEAN_STACK_MANIFEST is not readable"
DB=${LEAN_DB:-/data/lean.sqlite}
[ -w "$(dirname "$DB")" ] || die "$(dirname "$DB") is not writable"
if [ -n "${LEAN_RPC_URL_FILE:-}" ]; then
  [ -r "$LEAN_RPC_URL_FILE" ] || die "LEAN_RPC_URL_FILE $LEAN_RPC_URL_FILE is not readable"
  K=$(head -1 "$LEAN_RPC_URL_FILE" | tr -d ' \r\n')
  [ -n "$K" ] || die "LEAN_RPC_URL_FILE is empty"
  export LEAN_RPC_URL="$K"; unset K
  # public DEVNET fallbacks only on devnet; any other cluster names its own (off = primary only)
  case "${LEAN_CLUSTER:-devnet}" in
    devnet) export LEAN_RPC_FALLBACKS=${LEAN_RPC_FALLBACKS:-https://api.devnet.solana.com,https://devnet.rpcpool.com} ;;
    *) export LEAN_RPC_FALLBACKS=${LEAN_RPC_FALLBACKS:-off} ;;
  esac
fi
cd /app || die "no /app"
exec ./node_modules/.bin/tsx src/lean/service.ts --stack "$LEAN_STACK_MANIFEST" --db "$DB" --port "${INDEXER_PORT:-8791}"
