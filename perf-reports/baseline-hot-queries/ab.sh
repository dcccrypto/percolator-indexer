#!/bin/bash
# X6: interleaved A/B in ONE session (host load drifts; interleaving spreads it over both arms), warm-up + 7 each:
#   fn    = SELECT * FROM volume_24h_by_slab('devnet')            (what StatsCollector calls)
#   body  = the function body with the literal                    (idx_trades_volume_24h, index-only)
#   brin  = body with idx_trades_volume_24h dropped in a rolled-back txn (baseline BRIN path, freshly summarized)
#   ab.sh <outdir>
set -uo pipefail
export LC_ALL=C
O=${1:?outdir}
P=(/opt/homebrew/opt/postgresql@16/bin/psql -h /tmp/idx-hotq-1211 -p 55661 -U postgres -X -d hotq)
B="SELECT t.slab_address, COALESCE(SUM(ABS(t.size)),0)::numeric, COUNT(*)::bigint FROM public.trades t WHERE t.network='devnet' AND t.is_liquidation=false AND t.size IS NOT NULL AND t.created_at >= NOW() - INTERVAL '24 hours' GROUP BY t.slab_address"
a=()
for i in 0 1 2 3 4 5 6 7; do
  a+=(-c "SELECT 'arm fn'"   -c "EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM public.volume_24h_by_slab('devnet')")
  a+=(-c "SELECT 'arm body'" -c "EXPLAIN (ANALYZE, BUFFERS) $B")
  a+=(-c "BEGIN" -c "DROP INDEX public.idx_trades_volume_24h" -c "SELECT 'arm brin'" -c "EXPLAIN (ANALYZE, BUFFERS) $B" -c "ROLLBACK")
done
"${P[@]}" "${a[@]}" < /dev/null > "$O/X6-S3-ab.plans.txt" 2>&1
awk '/arm (fn|body|brin)$/{arm=$2} /Execution Time/{n[arm]++; if (n[arm]>1) print arm, $3}' "$O/X6-S3-ab.plans.txt" | sort -k1,1 -k2n \
  | awk '{n[$1]++; v[$1,n[$1]]=$2; s[$1]=s[$1]" "$2} END{for (k in n) { i95=int(0.95*n[k]+0.999); printf "X6 %-5s runs=%d p50=%s p95=%s all:%s ms\n", k, n[k], v[k,int((n[k]+1)/2)], v[k,i95], s[k] } }' | sort | tee "$O/summary-X6.txt"
