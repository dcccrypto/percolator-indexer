#!/bin/bash
# mutants.sh [outdir] : sensitivity control. Each mutants/M*.sql is applied to rls_supa inside ONE transaction, then the
# catalog + raw-SQL probe run in that same transaction, which is rolled back. matrix.mjs flags must go non-zero for
# every mutant (the base run has all flags at 0).
set -u
H=$(cd "$(dirname "$0")" && pwd)
O=${1:-$H/../out}/mutants
mkdir -p "$O"
for m in "$H"/mutants/M*.sql; do
  n=$(basename "$m" .sql); mkdir -p "$O/$n"
  {
    echo 'BEGIN;'
    echo "\\i $m"
    echo "\\o $O/$n/catalog-supa.txt"
    echo "\\i $H/catalog.sql"
    echo "\\o $O/$n/sql-supa.txt"
    echo "\\i $H/sqlprobe.sql"
    echo '\o'
    echo 'ROLLBACK;'
  } >"$O/$n/run.sql"
  "$H/psql" -d rls_supa -q -v ON_ERROR_STOP=1 -f "$O/$n/run.sql" >"$O/$n/psql.log" 2>&1 || { echo "$n: psql failed"; tail -3 "$O/$n/psql.log"; continue; }
  node "$H/matrix.mjs" "$O/$n" >"$O/$n/matrix.md"
  printf '%s: %s\n' "$n" "$(grep -E '^- ' "$O/$n/matrix.md" | grep -vE ': 0$' | sed -E 's/^- //' | cut -d: -f1,2 | tr '\n' ';')"
done
