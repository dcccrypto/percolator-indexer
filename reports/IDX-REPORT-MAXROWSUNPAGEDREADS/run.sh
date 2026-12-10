#!/bin/bash
# run.sh [worktree] — scratch PG16 + 26 migrations at worktree HEAD + real PostgREST 16.6 (max_rows 1000),
# then measure.mts through proxy.mjs. Results: out/results.json, out/measure.stdout.log. Fake local values only.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
WT=${1:-/Users/khubair/agent-work/wt/J-20261210-IDX-REPORT-MAXROWSUNPAGEDREADS}
export SLRC_D=/tmp/idx-mrun-20261210 SLRC_PGPORT=55517 SLRC_PRPORT=54817 SLRC_DB=mrun SLRC_MAXROWS=${MR_MAXROWS:-1000}
OUT=${MR_OUT:-$HERE/out}; mkdir -p "$OUT"
PX=54917
[ -n "${MR_SKIP_SETUP:-}" ] || "$HERE/setup.sh" "$WT"
JWT=$(cat "$SLRC_D/service.jwt")
: >"$OUT/proxy.jsonl"
node "$HERE/proxy.mjs" "$PX" "$SLRC_PRPORT" "$OUT/proxy.jsonl" >"$OUT/proxy.out" 2>&1 &
PXPID=$!
sleep 1
( cd "$WT" && SUPABASE_URL="http://127.0.0.1:$PX" SUPABASE_KEY="$JWT" HELIUS_API_KEY=fake-local NETWORK=devnet PROGRAM_ID=FxfD37s1AZTeWfFQps9Zpebi2dNQ9QSSDtfMKdbsfKrD \
  MR_WT="$WT" MR_OUT="$OUT" MR_PROXYLOG="$OUT/proxy.jsonl" \
  "$WT/node_modules/.bin/tsx" "$HERE/measure.mts" >"$OUT/measure.stdout.log" 2>"$OUT/measure.stderr.log" ) || echo "measure exit $?"
kill $PXPID 2>/dev/null || true
cat "$OUT/measure.stdout.log"
