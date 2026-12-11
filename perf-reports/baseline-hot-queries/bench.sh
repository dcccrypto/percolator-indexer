#!/bin/bash
# EXPLAIN (ANALYZE, BUFFERS) x5 for the three hot statements on the seeded scratch cluster.
#   bench.sh <outdir> [label]          (cluster from setup.sh + seed.sql must be running)
# S1 trade upsert    : src/db/insertTradeRow.ts:211-219 (insertTradeRows -> PostgREST upsert, ignoreDuplicates)
#                      10-row batch = 5 new legs + 5 already-indexed legs; each run BEGIN .. ROLLBACK.
# S2 position lookup : src/db/traderNetPosition.ts:84-93 (fetchTraderPositionEvidence, PAGE 1000, page 1)
#                      S2a hottest (trader,slab,asset) tuple, S2b a median tuple.
# S3 24h volume      : supabase/migrations/20260726180000_volume_rollup_fn.sql via StatsCollector.ts:592 rpc;
#                      plan of the function body captured with auto_explain (nested) at NOTICE level.
set -uo pipefail
export LC_ALL=C
H=$(cd "$(dirname "$0")" && pwd)
O=${1:?outdir}; LABEL=${2:-base}
mkdir -p "$O"
P=(/opt/homebrew/opt/postgresql@16/bin/psql -h /tmp/idx-hotq-1211 -p 55661 -U postgres -X -d hotq -v ON_ERROR_STOP=1)

# ---- inputs (deterministic: picked by rank, not random) ----
read -r HOT_T HOT_S HOT_A HOT_N < <("${P[@]}" -AtF ' ' -c "
  select trader, slab_address, asset_index, count(*) c from trades group by 1,2,3 order by c desc, 1,2,3 limit 1")
read -r MED_T MED_S MED_A MED_N < <("${P[@]}" -AtF ' ' -c "
  with g as (select trader, slab_address, asset_index, count(*) c from trades group by 1,2,3)
  select * from g order by c, 1,2,3 offset (select count(*)/2 from g) limit 1")
echo "S2a hot tuple rows=$HOT_N  S2b median tuple rows=$MED_N" | tee "$O/inputs-$LABEL.txt"

# 10-row batch: 5 existing legs (duplicates) + 5 new legs, same column set toDbRow() sends.
BATCH=$("${P[@]}" -At -c "
  select json_agg(r) from (
    (select slab_address, trader, side, size::text as size, price::text as price, fee::text as fee, tx_signature,
            asset_index, leg_index, is_liquidation, network, size_provenance, price_lot_exp
       from trades where not is_liquidation order by tx_signature limit 5)
    union all
    (select slab_address, trader, side, size::text, price::text, fee::text, 'NEW' || md5('new' || g) || md5('wen' || g),
            0, 0, false, 'devnet', 'matcher_exact', null::smallint
       from (select * from trades where not is_liquidation order by tx_signature limit 5) t,
            lateral (select t.tx_signature as g) x)
  ) r")
printf '%s\n' "$BATCH" > "$O/batch-$LABEL.json"

S1="INSERT INTO public.trades (slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index,
      is_liquidation, network, size_provenance, price_lot_exp)
    SELECT slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index,
      is_liquidation, network, size_provenance, price_lot_exp
    FROM json_populate_recordset(NULL::public.trades, \$b\$$BATCH\$b\$)
    ON CONFLICT (tx_signature, asset_index, leg_index) DO NOTHING
    RETURNING tx_signature, asset_index, leg_index"
s2() { echo "SELECT side, size, is_liquidation, created_at, tx_signature FROM public.trades
    WHERE trader = '$1' AND slab_address = '$2' AND asset_index = $3 AND network = 'devnet'
      AND tx_signature <> 'ExcludeSig' ORDER BY id ASC LIMIT 1000 OFFSET 0"; }
S2A=$(s2 "$HOT_T" "$HOT_S" "$HOT_A"); S2B=$(s2 "$MED_T" "$MED_S" "$MED_A")
S3="SELECT * FROM public.volume_24h_by_slab('devnet')"

"${P[@]}" -q -c "select pg_stat_reset()" >/dev/null
run() { # name sql [prefix] [suffix]
  local name=$1 sql=$2 pre=${3:-} post=${4:-}
  : > "$O/$name-$LABEL.plans.txt"
  for i in 1 2 3 4 5; do
    { echo "== run $i"; "${P[@]}" -c "SET client_min_messages=notice" \
        -c "$pre" -c "EXPLAIN (ANALYZE, BUFFERS, VERBOSE OFF) $sql" -c "$post" 2>&1; } >> "$O/$name-$LABEL.plans.txt"
  done
  grep -oE 'Execution Time: [0-9.]+' "$O/$name-$LABEL.plans.txt" | awk '{print $3}' > "$O/$name-$LABEL.ms"
  # Pooled: ONE backend (as PostgREST's pool), 1 untimed warm-up then 5 timed runs.
  local args=(-c "SET client_min_messages=notice") i
  for i in 0 1 2 3 4 5; do
    args+=(-c "SELECT 'pooled run $i'")
    [ -n "$pre" ] && args+=(-c "$pre")
    args+=(-c "EXPLAIN (ANALYZE, BUFFERS) $sql")
    [ -n "$post" ] && args+=(-c "$post")
  done
  "${P[@]}" "${args[@]}" > "$O/$name-pooled-$LABEL.plans.txt" 2>&1
  grep -oE 'Execution Time: [0-9.]+' "$O/$name-pooled-$LABEL.plans.txt" | awk 'NR>1{print $3}' > "$O/$name-pooled-$LABEL.ms"
}
AE="LOAD 'auto_explain'; SET auto_explain.log_min_duration=0; SET auto_explain.log_analyze=on; SET auto_explain.log_buffers=on; SET auto_explain.log_nested_statements=on; SET auto_explain.log_level=notice"
run S1 "$S1" "BEGIN" "ROLLBACK"
run S2a "$S2A"
run S2b "$S2B"
run S3 "$S3" "$AE" "SELECT 1"
# S3 body run directly (custom plan with the literal) for comparison with the function's generic plan.
S3B="SELECT t.slab_address, COALESCE(SUM(ABS(t.size)),0)::numeric, COUNT(*)::bigint FROM public.trades t
  WHERE t.network='devnet' AND t.is_liquidation=false AND t.size IS NOT NULL AND t.created_at >= NOW() - INTERVAL '24 hours'
  GROUP BY t.slab_address"
run S3body "$S3B"

"${P[@]}" -c "select indexrelname, idx_scan, idx_tup_read, pg_size_pretty(pg_relation_size(indexrelid)) size, pg_relation_size(indexrelid) bytes
  from pg_stat_user_indexes where relname='trades' order by bytes desc" > "$O/index-usage-$LABEL.txt"
"${P[@]}" -c "select pg_size_pretty(pg_relation_size('public.trades')) heap, pg_size_pretty(pg_indexes_size('public.trades')) all_indexes" >> "$O/index-usage-$LABEL.txt"

for n in S1 S2a S2b S3 S3body S1-pooled S2a-pooled S2b-pooled S3-pooled S3body-pooled; do
  sort -n "$O/$n-$LABEL.ms" | awk -v n=$n '{a[NR]=$1} END {p50=a[int((NR+1)/2)]; i95=int(0.95*NR+0.999); if(i95<1)i95=1; printf "%-14s runs=%s p50=%.3f ms p95=%.3f ms all=", n, NR, p50, a[i95]; for(i=1;i<=NR;i++) printf "%s%s", a[i], (i<NR?",":"\n")}'
done | tee "$O/summary-$LABEL.txt"
