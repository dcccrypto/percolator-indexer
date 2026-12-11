#!/bin/bash
# X5: what S2a / S3 fall back to with ONLY the v17_baseline indexes (the two 2026-11 indexes dropped inside one
# rolled-back txn): idx_trades_position_lookup_cover (20261115) and idx_trades_volume_24h (20261115).
#   baseline-only.sh <outdir>      one session, warm-up + 5 per statement, interleaved.
set -uo pipefail
export LC_ALL=C
O=${1:?outdir}
P=(/opt/homebrew/opt/postgresql@16/bin/psql -h /tmp/idx-hotq-1211 -p 55661 -U postgres -X -d hotq)
IFS='|' read -r T S A < <("${P[@]}" -AtF '|' -c "select trader, slab_address, asset_index from trades group by 1,2,3 order by count(*) desc,1,2,3 limit 1")
Q2="SELECT side, size, is_liquidation, created_at, tx_signature FROM public.trades WHERE trader='$T' AND slab_address='$S' AND asset_index=$A AND network='devnet' AND tx_signature <> 'ExcludeSig' ORDER BY id LIMIT 1000 OFFSET 0"
Q3="SELECT t.slab_address, COALESCE(SUM(ABS(t.size)),0)::numeric, COUNT(*)::bigint FROM public.trades t WHERE t.network='devnet' AND t.is_liquidation=false AND t.size IS NOT NULL AND t.created_at >= NOW() - INTERVAL '24 hours' GROUP BY t.slab_address"
a=(-c "BEGIN" -c "DROP INDEX public.idx_trades_position_lookup_cover, public.idx_trades_volume_24h")
for i in 0 1 2 3 4 5; do a+=(-c "EXPLAIN (ANALYZE, BUFFERS) $Q2" -c "EXPLAIN (ANALYZE, BUFFERS) $Q3"); done
a+=(-c "ROLLBACK")
"${P[@]}" "${a[@]}" < /dev/null > "$O/X5-baseline-only.plans.txt" 2>&1
grep -oE 'Execution Time: [0-9.]+' "$O/X5-baseline-only.plans.txt" | awk 'NR>2{print (NR%2?"S2a":"S3"), $3}' \
  | sort -k1,1 -k2n | awk '{s[$1]=s[$1]" "$2; n[$1]++; v[$1,n[$1]]=$2} END{for(k in s) printf "baseline-only %s p50=%s p95=%s all:%s ms\n", k, v[k,3], v[k,5], s[k]}' | tee "$O/summary-X5.txt"
