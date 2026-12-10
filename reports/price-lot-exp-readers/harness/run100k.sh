#!/bin/bash
# run100k.sh [oldest|random ...] : seed100k.sql in each mode, then run100k.mjs -> ../logs/run100k-<mode>.json
set -u
H=$(cd "$(dirname "$0")" && pwd)
D=${PLE_D:-/tmp/idx-ple-20261210}; PORT=${PLE_PGPORT:-55652}; PRPORT=${PLE_PRPORT:-54652}
for MODE in "${@:-oldest random}"; do for M in $MODE; do
  /opt/homebrew/opt/postgresql@16/bin/psql -h "$D" -p "$PORT" -U postgres -X -d plx -q -v mode="$M" -f "$H/seed100k.sql" | tee "$H/../logs/seed100k-$M.out"
  (cd "$H" && INDEXER_DATABASE_URL="postgres://postgres@127.0.0.1:$PORT/plx" PR="http://127.0.0.1:$PRPORT" SVC_JWT_FILE="$D/service_role.jwt" \
    node run100k.mjs "$M" >"$H/../logs/run100k-$M.json") || { echo "run100k $M failed"; exit 1; }
  echo "wrote logs/run100k-$M.json"
done; done
