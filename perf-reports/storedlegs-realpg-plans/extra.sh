#!/bin/bash
# extra.sh   (after bench.sh A-repo; warm only, one session each)
# X1 state B "hosted before db/manual": BEGIN; DROP INDEX idx_trades_position_lookup_cover; 20 warm R3 runs; ROLLBACK.
#    (populated hosted table: the 20261114/20261115 stand-ins only WARN, so neither position index exists.)
# X2 whole fetchTraderPositionEvidence for the 100k-fill whale: 101 sequential pages (last one empty),
#    OFFSET paging (today, q_pos) vs keyset paging (q_pos_ks: id > last, as storedLegs.readAllPages) - 7 reps.
set -uo pipefail
H=$(cd "$(dirname "$0")" && pwd)
O="$H/out/extra"; mkdir -p "$O"
P=("$H/psql.sh" -v ON_ERROR_STOP=1)
EX="EXPLAIN (ANALYZE, BUFFERS, SETTINGS)"
KS='PREPARE q_pos_ks AS WITH pgrst_source AS ( SELECT "public"."trades"."side", "public"."trades"."size", "public"."trades"."is_liquidation", "public"."trades"."created_at", "public"."trades"."tx_signature" FROM "public"."trades" WHERE  "public"."trades"."trader" = $1 AND  "public"."trades"."slab_address" = $2 AND  "public"."trades"."asset_index" = $3 AND  "public"."trades"."network" = $4 AND  "public"."trades"."tx_signature" <> $5 AND  "public"."trades"."id" > $6  ORDER BY "public"."trades"."id" ASC  LIMIT $7 OFFSET $8 )  SELECT null::bigint AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, coalesce(json_agg(_postgrest_t), '"'"'[]'"'"') AS body, nullif(current_setting('"'"'response.headers'"'"', true), '"'"''"'"') AS response_headers, nullif(current_setting('"'"'response.status'"'"', true), '"'"''"'"') AS response_status, '"'"''"'"' AS response_inserted FROM ( SELECT * FROM pgrst_source ) _postgrest_t'

# ---- X1
for c in R3med R3hot R3whale_p1 R3whale_p100; do
  a=$("${P[@]}" -Atc "select args from bench_inputs where rcase='$c' and i=0" < /dev/null)
  args=(-f "$H/queries.sql" -c "BEGIN" -c "DROP INDEX idx_trades_position_lookup_cover" -c "EXECUTE q_pos($a)")
  for r in $(seq 1 20); do args+=(-c "SELECT '== run $r'" -c "$EX EXECUTE q_pos($a)"); done
  args+=(-c "ROLLBACK")
  "${P[@]}" -q "${args[@]}" > "$O/warm-B_$c.txt" 2>&1 < /dev/null
done

# ---- X2
W=$("${P[@]}" -Atc "select format('%L, %L, %s, %L, %L', trader, slab_address, asset_index, 'devnet', repeat('X', 88)) from trades where trader like 'Whale%' limit 1" < /dev/null)
# page boundary ids (last id of each full page), in the id order the read uses
B=(); while read -r x; do B+=("$x"); done < <("${P[@]}" -Atc "select id from (select id, row_number() over (order by id) rn from trades where trader like 'Whale%') x where rn % 1000 = 0 order by id" < /dev/null)
off=(-f "$H/queries.sql"); ks=(-f "$H/queries.sql" -c "$KS")
for rep in $(seq 0 7); do
  off+=(-c "SELECT '== rep $rep'"); ks+=(-c "SELECT '== rep $rep'")
  for p in $(seq 0 100); do
    off+=(-c "$EX EXECUTE q_pos($W, 1000, $((p * 1000)))")
    if [ $p -eq 0 ]; then ks+=(-c "$EX EXECUTE q_pos($W, 1000, 0)")
    else ks+=(-c "$EX EXECUTE q_pos_ks($W, '${B[$((p - 1))]}', 1000, 0)"); fi
  done
done
"${P[@]}" -q "${off[@]}" > "$O/whale-full-offset.txt" 2>&1 < /dev/null
"${P[@]}" -q "${ks[@]}" > "$O/whale-full-keyset.txt" 2>&1 < /dev/null
for f in offset keyset; do
  awk -v f=$f '/== rep/{r=$3} /Execution Time/{s[r]+=$3; n[r]++} END{for (k in s) if (k>0) printf "%s rep %s pages %d total_exec_ms %.1f\n", f, k, n[k], s[k]}' "$O/whale-full-$f.txt" | sort -k3n
done | tee "$O/whale-full-summary.txt"
echo done-extra
