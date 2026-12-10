#!/bin/bash
# run.sh <worktree> [outdir] : one command for the whole measurement.
#   setup (2 fresh DBs, all migrations, seed, PostgREST) -> catalog -> raw SQL SET ROLE probe -> HTTP probe -> matrix.md
set -u
WT=${1:?worktree}
H=$(cd "$(dirname "$0")" && pwd)
O=${2:-$H/../out}
mkdir -p "$O"
"$H/setup.sh" "$WT" | tee "$O/setup.txt" || exit 1
for m in supa plain; do
  "$H/psql" -d rls_$m -f "$H/catalog.sql" >"$O/catalog-$m.txt" 2>&1
  "$H/psql" -d rls_$m -q -f "$H/sqlprobe.sql" >"$O/sql-$m.txt" 2>&1 || { echo "sqlprobe failed [$m]"; tail "$O/sql-$m.txt"; exit 1; }
done
node "$H/httpprobe.mjs" >"$O/http-supa.txt" || exit 1
"$H/timeline.sh" >"$O/timeline.txt" || exit 1
node "$H/matrix.mjs" "$O" >"$O/matrix.md" || exit 1
grep -c . "$O/sql-supa.txt" "$O/sql-plain.txt" "$O/http-supa.txt"
echo "matrix: $O/matrix.md"
