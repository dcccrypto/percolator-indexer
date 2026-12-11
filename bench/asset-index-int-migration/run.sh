#!/bin/bash
# 20261120120000_trades_asset_index_integer.sql vs a lower-lock shadow-column rollout, on a throwaway PG16
# with the full migration chain and N seeded trades.
#   run.sh <DIRECT|SHADOW> <label> [N=1000000]
# A writer loop (INSERT every ~100 ms) and a reader loop (position-lookup SELECT every ~100 ms) run for the
# whole migration phase; each statement's latency is logged. A lock monitor polls pg_locks every 10 ms.
set -uo pipefail
export LC_ALL=C
MODE=$1; LABEL=$2; N=${3:-1000000}
H=$(cd "$(dirname "$0")/.." && pwd)
WT=/Users/khubair/agent-work/wt/J-20261211-IDX-REPORT-ASSETINDEXINTEGERMIGRATION
MIG=$WT/supabase/migrations; MAN=$WT/db/manual
OLD=/Users/khubair/agent-worker/reports/IDX-REPORT-ASSETINDEXINTTYPECHANGE/scripts
TARGET=20261120120000_trades_asset_index_integer.sql
BIN=/opt/homebrew/opt/postgresql@16/bin; PORT=55751
[ "$MODE" = SHADOW ] && PORT=55752
D=/tmp/idx-aiim-20261211/$LABEL; O=$H/out/$LABEL
rm -rf "$D" "$O"; mkdir -p "$D" "$O"
ts() { perl -MTime::HiRes=time -e 'printf "%.3f", time'; }
"$BIN/initdb" -D "$D/data" -U postgres --auth=trust -E UTF8 --locale=C > "$O/initdb.log" 2>&1 || { echo initdb failed; exit 1; }
"$BIN/pg_ctl" -D "$D/data" -l "$D/pg.log" -o "-p $PORT -k $D -c listen_addresses='' -c wal_level=logical -c log_lock_waits=on -c deadlock_timeout=200ms" -w start > "$O/pg_ctl.log" 2>&1 || { echo start failed; exit 1; }
LOOPS=()
cleanup() { for p in "${LOOPS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null; done; "$BIN/pg_ctl" -D "$D/data" -m fast stop >/dev/null 2>&1; }
trap cleanup EXIT
PSQL=("$BIN/psql" -h "$D" -p $PORT -U postgres -X -d aiim)
"$BIN/psql" -h "$D" -p $PORT -U postgres -X -d postgres -Atc "select version()" > "$O/version.txt"
"$BIN/psql" -h "$D" -p $PORT -U postgres -X -d postgres -qc "CREATE DATABASE aiim" || exit 1
"${PSQL[@]}" -q -v ON_ERROR_STOP=1 -v DBNAME=aiim -f "$OLD/stub.sql" > "$O/stub.log" 2>&1 || { echo stub failed; exit 1; }
step() { printf '%s\t%s\trc=%s\t%.3fs\n' "$1" "$2" "$3" "$4" >> "$O/steps.tsv"; }
apply() { local b; b=$(basename "$1"); local t0; t0=$(ts)
  "${PSQL[@]}" -1 -v ON_ERROR_STOP=1 -f "$1" >> "$O/apply.log" 2>&1; local rc=$?
  step pre "$b" $rc "$(echo "$(ts) - $t0" | bc)"; [ $rc -eq 0 ] || { echo "apply $b failed"; exit 1; }; }
run_sql() { local t0; t0=$(ts); "${PSQL[@]}" -v ON_ERROR_STOP=1 -c '\timing on' -f "$2" > "$O/$1.log" 2>&1; local rc=$?
  step mig "$1" $rc "$(echo "$(ts) - $t0" | bc)"; return $rc; }
printf 'phase\tstep\trc\twall\n' > "$O/steps.tsv"
# full chain before the target on an empty DB (stand-ins build the indexes), then seed
for f in "$MIG"/*.sql; do b=$(basename "$f"); [[ "$b" < "$TARGET" ]] || continue; apply "$f"; done
t0=$(ts)
"${PSQL[@]}" -qAt -c "SELECT pg_get_indexdef(i.indexrelid) || ';' FROM pg_index i WHERE i.indrelid = 'public.trades'::regclass AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid)" > "$O/seed-indexdefs.sql"
"${PSQL[@]}" -qAt -c "SELECT 'DROP INDEX public.' || quote_ident(c.relname) || ';' FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = 'public.trades'::regclass AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid)" > "$O/seed-dropdefs.sql"
"${PSQL[@]}" -q -v ON_ERROR_STOP=1 -f "$O/seed-dropdefs.sql" > "$O/seed.log" 2>&1 || { echo drop failed; exit 1; }
PGOPTIONS='-c synchronous_commit=off' "${PSQL[@]}" -q -v ON_ERROR_STOP=1 -v N=$N -f "$H/scripts/seed.sql" >> "$O/seed.log" 2>&1 || { echo seed failed; cat "$O/seed.log"; exit 1; }
PGOPTIONS='-c maintenance_work_mem=256MB' "${PSQL[@]}" -q -v ON_ERROR_STOP=1 -f "$O/seed-indexdefs.sql" >> "$O/seed.log" 2>&1 || { echo reindex failed; exit 1; }
# db/manual 1114/1115 as on the live DB (cover index), then VACUUM ANALYZE
"${PSQL[@]}" -v ON_ERROR_STOP=1 -f "$MAN/20261115120000_trades_covering_read_indexes.sql" >> "$O/seed.log" 2>&1
"${PSQL[@]}" -qc "VACUUM ANALYZE trades" -c "CHECKPOINT" >> "$O/seed.log" 2>&1
step seed "N=$N" 0 "$(echo "$(ts) - $t0" | bc)"
"${PSQL[@]}" -qAt -c "SELECT pg_size_pretty(pg_relation_size('trades')), pg_size_pretty(pg_total_relation_size('trades')), count(*) FROM trades" > "$O/size-before.txt"
"${PSQL[@]}" -q -f "$OLD/catalog.sql" > "$O/catalog-before.txt" 2>"$O/catalog-before.err"
"${PSQL[@]}" -q -f "$H/scripts/rows.sql" > "$O/rows-before.txt" 2>"$O/rows-before.err"
"${PSQL[@]}" -q -f "$H/scripts/range.sql" > "$O/range-before.txt" 2>&1
# ---- load loops + lock monitor ----
mkloop() { # $1 = name, $2 = SQL; 20000 iterations, killed at the end of the phase
  local f="$D/$1.sql"; : > "$f"; echo '\timing on' >> "$f"
  for i in $(seq 1 20000); do echo "$2" >> "$f"; echo "SELECT pg_sleep(0.1);" >> "$f"; done; echo "$f"; }
WF=$(mkloop writer "INSERT INTO trades (slab_address, trader, side, size, price, tx_signature, asset_index, leg_index) VALUES ('slab0000000000000000000000000000000000000007', 'probe', NULL, NULL, NULL, 'probe-' || gen_random_uuid(), 3, 0) RETURNING extract(epoch FROM clock_timestamp());")
RF=$(mkloop reader "SELECT extract(epoch FROM clock_timestamp()), count(*) FROM trades WHERE trader = 'trader0000000000000000000000000000000000000125' AND slab_address = 'slab0000000000000000000000000000000000000007' AND asset_index = 3 AND network = 'devnet';")
"${PSQL[@]}" -qAt -f "$WF" > "$O/load-writer.log" 2>&1 & LOOPS+=($!)
"${PSQL[@]}" -qAt -f "$RF" > "$O/load-reader.log" 2>&1 & LOOPS+=($!)
"${PSQL[@]}" -q -c "SET application_name='lockmon'" -c "DO \$\$ DECLARE prev text := ''; cur text; t0 timestamptz := clock_timestamp(); BEGIN
  LOOP
    PERFORM pg_stat_clear_snapshot();
    SELECT coalesce(string_agg(DISTINCT mode, ',' ORDER BY mode), '') INTO cur FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
      WHERE l.relation = 'public.trades'::regclass AND l.granted AND a.application_name = 'mig'
        AND l.mode IN ('AccessExclusiveLock','ShareLock','ShareRowExclusiveLock','ExclusiveLock','ShareUpdateExclusiveLock');
    IF cur IS DISTINCT FROM prev THEN RAISE NOTICE 'LOCK % %', extract(epoch FROM clock_timestamp()), cur; prev := cur; END IF;
    EXIT WHEN clock_timestamp() - t0 > interval '40 minutes' OR EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'stopmon');
    COMMIT;
    PERFORM pg_sleep(0.01);
  END LOOP; END \$\$" > "$O/lockmon.log" 2>&1 &
MON=$!
sleep 3
T0=$(ts); echo "mig_start=$T0" > "$O/mig-times.txt"
export PGAPPNAME=mig
if [ "$MODE" = DIRECT ]; then
  run_sql direct "$MIG/$TARGET"
else
  run_sql shadow-1-add "$H/scripts/shadow-1-add.sql" && \
  run_sql shadow-2-backfill "$H/scripts/shadow-2-backfill.sql" && \
  run_sql shadow-3-index "$H/scripts/shadow-3-index.sql" && \
  run_sql shadow-4-swap "$H/scripts/shadow-4-swap.sql"
fi
unset PGAPPNAME
T1=$(ts); echo "mig_end=$T1" >> "$O/mig-times.txt"
sleep 3
"${PSQL[@]}" -qAt -c "SET application_name='stopmon'" -c "SELECT pg_sleep(0.2)" >/dev/null
wait $MON
for p in "${LOOPS[@]}"; do kill "$p" 2>/dev/null; done; LOOPS=()
[ "$MODE" = DIRECT ] && "${PSQL[@]}" -qc "ANALYZE trades (asset_index)"
"${PSQL[@]}" -qAt -c "SELECT pg_size_pretty(pg_relation_size('trades')), pg_size_pretty(pg_total_relation_size('trades')), count(*) FROM trades" > "$O/size-after.txt"
"${PSQL[@]}" -q -f "$OLD/catalog.sql" > "$O/catalog-after.txt" 2>"$O/catalog-after.err"
"${PSQL[@]}" -q -f "$H/scripts/rows.sql" > "$O/rows-after.txt" 2>"$O/rows-after.err"
"${PSQL[@]}" -q -f "$H/scripts/range.sql" > "$O/range-after.txt" 2>&1
"${PSQL[@]}" -qAt -c "SELECT 'probe_rows', count(*), count(*) FILTER (WHERE asset_index = 3) FROM trades WHERE trader = 'probe'" > "$O/probes.txt"
# the rest of the chain after the target
for f in "$MIG"/*.sql; do b=$(basename "$f"); [[ "$b" > "$TARGET" ]] || continue; apply "$f"; done
grep -E 'lock|duration' "$D/pg.log" | grep -v -i checkpoint > "$O/pg-lockwaits.log" || true
echo "done $LABEL"
