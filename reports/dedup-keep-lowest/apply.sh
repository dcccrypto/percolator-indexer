#!/bin/bash
# apply.sh <dbname> <migrations dir> [stop-before-prefix]
# Creates <dbname> fresh, applies the Supabase role stub, then every migration in filename order
# (optionally stopping BEFORE the first file whose name starts with <stop-before-prefix>).
set -euo pipefail
DB=$1; MIG=$2; STOP=${3:-}
H=$(cd "$(dirname "$0")" && pwd)
P="$H/psql -q"
$P -d postgres -c "DROP DATABASE IF EXISTS $DB" -c "CREATE DATABASE $DB"
$P -d $DB -v ON_ERROR_STOP=1 -v DBNAME=$DB -v DEFAULTS_ON="" -f $H/supabase_stub.sql
for f in "$MIG"/*.sql; do
  b=$(basename $f)
  if [ -n "$STOP" ] && [[ "$b" == "$STOP"* ]]; then echo "== stop before $b"; break; fi
  echo "== $b"
  case "$b" in 20261001020000_*)
    # Same harness stub as idx-rls-anon-write-probe: prod markets.keeper_status is added outside repo SQL.
    $P -d $DB -v ON_ERROR_STOP=1 -c "ALTER TABLE public.markets ADD COLUMN IF NOT EXISTS keeper_status text NOT NULL DEFAULT 'retired'";;
  esac
  $P -d $DB -v ON_ERROR_STOP=1 -f "$f" 2>&1 | sed 's/^/   /'
done
