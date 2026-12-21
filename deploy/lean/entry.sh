#!/bin/bash
# entry.sh: Lean indexer. Secrets are files, never printed (no `set -x`).
#   LEAN_RPC_URL_FILE  first line = keyed RPC url -> LEAN_RPC_URL; public endpoints stay as LEAN_RPC_FALLBACKS (same as the Mac launcher indexer-run.sh)
#   LEAN_STACK_MANIFEST (public manifest, /config/stack-manifest.public.json), LEAN_DB (/data/lean.sqlite), INDEXER_PORT (8791), LEAN_CLUSTER (devnet default via the manifest)
set -u
set +x
die() { echo "entry: $*" >&2; exit 2; }
[ -r "${LEAN_STACK_MANIFEST:?}" ] || die "stack manifest $LEAN_STACK_MANIFEST is not readable"
DB=${LEAN_DB:-/data/lean.sqlite}
[ -w "$(dirname "$DB")" ] || die "$(dirname "$DB") is not writable"
if [ -n "${LEAN_RPC_URL_FILE:-}" ]; then
  [ -r "$LEAN_RPC_URL_FILE" ] || die "LEAN_RPC_URL_FILE $LEAN_RPC_URL_FILE is not readable"
  K=$(head -1 "$LEAN_RPC_URL_FILE" | tr -d ' \r\n')
  [ -n "$K" ] || die "LEAN_RPC_URL_FILE is empty"
  export LEAN_RPC_URL="$K"; unset K
  export LEAN_RPC_FALLBACKS=${LEAN_RPC_FALLBACKS:-https://api.devnet.solana.com,https://devnet.rpcpool.com}
fi
cd /app || die "no /app"
exec ./node_modules/.bin/tsx src/lean/service.ts --stack "$LEAN_STACK_MANIFEST" --db "$DB" --port "${INDEXER_PORT:-8791}"
