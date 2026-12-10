#!/bin/bash
# apply.sh <migrations dir>: fresh $TCTW_DB, Supabase role stub, then EVERY migration in filename order
# (ON_ERROR_STOP per file; a failing file is reported and the run continues).
set -uo pipefail
export LC_ALL=C
MIG=$1
PORT=${TCTW_PGPORT:-55716}; DB=${TCTW_DB:-tctw}
H=$(cd "$(dirname "$0")" && pwd)
P="/opt/homebrew/opt/postgresql@16/bin/psql -X -q -h 127.0.0.1 -p $PORT -U postgres"
$P -d postgres -c "DROP DATABASE IF EXISTS $DB" -c "CREATE DATABASE $DB" || exit 1
$P -d $DB -v ON_ERROR_STOP=1 -v DBNAME=$DB -v DEFAULTS_ON="" -f $H/supabase_stub.sql >/dev/null || exit 1
ok=0; bad=0; n=0
for f in "$MIG"/*.sql; do
  b=$(basename $f); n=$((n+1))
  if out=$($P -d $DB -v ON_ERROR_STOP=1 -f "$f" 2>&1); then ok=$((ok+1)); else bad=$((bad+1)); echo "FAIL $b: $(echo "$out" | grep -m1 ERROR)"; fi
done
echo "migrations files=$n applied_ok=$ok failed=$bad"
