#!/bin/bash
# run_all.sh <worktree>: scratch PG16 -> ALL migrations -> final unique indexes on trades -> real PostgREST 16.6 ->
# per-writer x case matrix (writers.realprest.test.ts, copied into <worktree>/tests for the run, then removed).
# Local 127.0.0.1 only. Rerun: ./run_all.sh ~/agent-work/wt/<job>   (~1 min)
set -uo pipefail
W=$1
H=$(cd "$(dirname "$0")" && pwd); O=$H/../out; mkdir -p $O
export TCTW_D=${TCTW_D:-/tmp/tctw} TCTW_PGPORT=${TCTW_PGPORT:-55716} TCTW_PRPORT=${TCTW_PRPORT:-54916} TCTW_DB=${TCTW_DB:-tctw}
MIG=$W/supabase/migrations
(cd $W && git rev-parse HEAD) > $O/base.txt
$H/pg.sh start || exit 1
trap '$H/pg.sh prest-stop 2>/dev/null; $H/pg.sh stop; rm -f $W/tests/zz-tctw-writers.realprest.test.ts' EXIT
$H/apply.sh $MIG 2>&1 | grep -v -e NOTICE -e wal_level -e HINT | tee $O/apply-pg16.txt
/opt/homebrew/opt/postgresql@16/bin/psql -X -h 127.0.0.1 -p $TCTW_PGPORT -U postgres -d $TCTW_DB -f $H/facts.sql > $O/facts-pg16.txt 2>&1
echo "facts rc=$?"
$H/pg.sh prest-start
cp $H/writers.realprest.test.ts $W/tests/zz-tctw-writers.realprest.test.ts
(cd $W && TCTW_OUT=$O/writers-pg16.json npx vitest run --maxWorkers=4 tests/zz-tctw-writers.realprest.test.ts > $O/writers-pg16.log 2>&1)
echo "writers rc=$? $(grep -E '^ +Tests' $O/writers-pg16.log)"
node $H/table.mjs $O/writers-pg16.json > $O/table.md && cat $O/table.md
