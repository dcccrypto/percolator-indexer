#!/bin/bash
# run.sh <migrations dir> — scratch PG16 only (pg.sh start first). ~10 s.
# 1. schema = every migration before 20260903120000 (b9ad44d snapshot)
# 2. seed.sql replays the in-window writer sequences
# 3. snapshot rows, apply 20260903120000 VERBATIM, report.sql
set -euo pipefail
MIG=$1
H=$(cd "$(dirname "$0")" && pwd)
P="$H/psql -q -v ON_ERROR_STOP=1 -d dkl_pre"
"$H/apply.sh" dkl_pre "$MIG" 20260903 >/dev/null
$P -f "$H/seed.sql"
$P -c "CREATE TABLE pre_rows AS SELECT * FROM trades; CREATE TABLE pre_ids AS SELECT id FROM trades;"
$P -c "SELECT count(*) AS rows_before_migration, count(*) FILTER (WHERE tx_signature IS NULL) AS nullsig_rows FROM trades"
echo "== applying $(ls "$MIG"/20260903120000_*.sql | xargs basename) verbatim"
$H/psql -v ON_ERROR_STOP=1 -d dkl_pre -1 -f "$MIG"/20260903120000_*.sql
$P -c "SELECT count(*) AS rows_after_migration FROM trades"
$H/psql -v ON_ERROR_STOP=1 -d dkl_pre -f "$H/report.sql"
