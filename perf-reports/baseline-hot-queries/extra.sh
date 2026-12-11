#!/bin/bash
# Follow-ups to bench.sh (same cluster, same inputs):
#  X1 S3 via the function WITHOUT auto_explain (auto_explain timing inflates the nested plan), pooled, warm-up + 5.
#  X2 S1 upsert with the 3 btree indexes the hot statements never use dropped inside the txn (rolled back),
#     to price their write cost. Uses out/batch-base.json written by bench.sh. Pooled, warm-up + 5, both arms
#     interleaved so host-load drift hits both equally.
set -uo pipefail
export LC_ALL=C
O=${1:?outdir}
P=(/opt/homebrew/opt/postgresql@16/bin/psql -h /tmp/idx-hotq-1211 -p 55661 -U postgres -X -d hotq -v ON_ERROR_STOP=1)
BATCH=$(cat "$O/batch-base.json")
S1="INSERT INTO public.trades (slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index,
      is_liquidation, network, size_provenance, price_lot_exp)
    SELECT slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index,
      is_liquidation, network, size_provenance, price_lot_exp
    FROM json_populate_recordset(NULL::public.trades, \$b\$$BATCH\$b\$)
    ON CONFLICT (tx_signature, asset_index, leg_index) DO NOTHING
    RETURNING tx_signature, asset_index, leg_index"
DROP3="DROP INDEX public.idx_trades_slab, public.idx_trades_network, public.idx_trades_trader_created"

a=(); for i in 0 1 2 3 4 5; do a+=(-c "EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM public.volume_24h_by_slab('devnet')"); done
"${P[@]}" "${a[@]}" > "$O/X1-S3-noautoexplain.plans.txt" 2>&1
grep -oE 'Execution Time: [0-9.]+' "$O/X1-S3-noautoexplain.plans.txt" | awk 'NR>1{print $3}' > "$O/X1-S3-noautoexplain.ms"

a=()
for i in 0 1 2 3 4 5; do
  a+=(-c "BEGIN" -c "EXPLAIN (ANALYZE, BUFFERS) $S1" -c "ROLLBACK")
  a+=(-c "BEGIN" -c "$DROP3" -c "EXPLAIN (ANALYZE, BUFFERS) $S1" -c "ROLLBACK")
done
"${P[@]}" "${a[@]}" > "$O/X2-S1-drop3.plans.txt" 2>&1
grep -oE 'Execution Time: [0-9.]+' "$O/X2-S1-drop3.plans.txt" | awk 'NR>2{ if ((NR%2)==1) print $3 > "'"$O"'/X2-S1-all8.ms"; else print $3 > "'"$O"'/X2-S1-drop3.ms" }'
# Insert-only cost per row at scale: 20k fresh rows, all 8 vs 5 indexes (rolled back), timed by psql.
INS="INSERT INTO public.trades (slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index, network, created_at)
  SELECT slab_address, trader, side, size, price, fee, 'BULK' || md5(id::text), asset_index, leg_index, network, now()
  FROM public.trades WHERE NOT is_liquidation ORDER BY id LIMIT 20000"
for r in 1 2 3; do
  "${P[@]}" -c "\\timing on" -c "BEGIN" -c "$INS" -c "ROLLBACK" 2>&1 | grep -oE 'Time: [0-9.]+' | sed -n 2p | awk '{print "all8 " $2}'
  "${P[@]}" -c "\\timing on" -c "BEGIN" -c "$DROP3" -c "$INS" -c "ROLLBACK" 2>&1 | grep -oE 'Time: [0-9.]+' | sed -n 3p | awk '{print "drop3 " $2}'
done > "$O/X3-bulk20k.txt"

for n in X1-S3-noautoexplain X2-S1-all8 X2-S1-drop3; do
  sort -n "$O/$n.ms" | awk -v n=$n '{a[NR]=$1} END {printf "%-22s runs=%s p50=%.3f ms p95=%.3f ms all=", n, NR, a[int((NR+1)/2)], a[NR]; for(i=1;i<=NR;i++) printf "%s%s", a[i], (i<NR?",":"\n")}'
done | tee "$O/summary-extra.txt"
awk '{s[$1]=s[$1] " " $2} END {for (k in s) print "X3-bulk20k " k ":" s[k] " ms"}' "$O/X3-bulk20k.txt" | tee -a "$O/summary-extra.txt"
# X3 left 120k dead rolled-back tuples (in the 24h range of idx_trades_volume_24h, unsummarized BRIN tail): clean up.
"${P[@]}" -c "VACUUM (ANALYZE) public.trades" < /dev/null
