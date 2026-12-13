#!/bin/bash
# EXPLAIN (ANALYZE, BUFFERS) x5 of every statement src/ and the launch app run on lp_vault_events / lp_vault_positions.
#   bench.sh <outdir>     (cluster from setup.sh + seed.sql running; psqlw in this dir)
# Reads are wrapped the way PostgREST wraps them (json_agg over the filtered/ordered/limited select);
# writes use PostgREST's INSERT .. SELECT FROM json_populate_recordset(..) ON CONFLICT shape, each run in BEGIN .. ROLLBACK.
# Inputs are picked by rank (deterministic), not at random.
set -uo pipefail
export LC_ALL=C
H=$(cd "$(dirname "$0")" && pwd)
O=${1:?outdir}; mkdir -p "$O"
P() { "$H/psqlw" -v ON_ERROR_STOP=1 "$@" < /dev/null; }
N=devnet
SUM="$O/summary.tsv"
printf 'id\tdesc\tmedian_ms\tmin_ms\tmax_ms\tshared_hit\tshared_read\tplan\n' > "$SUM"

# ---- one statement, 5 runs ----
ex() { # id desc write(0/1) sql
  local id=$1 desc=$2 w=$3 sql=$4 r t ts=()
  for r in 1 2 3 4 5; do
    if [ "$w" = 1 ]; then P -c "BEGIN" -c "EXPLAIN (ANALYZE, BUFFERS) $sql" -c "ROLLBACK" > "$O/$id.r$r.txt" 2>&1
    else P -c "EXPLAIN (ANALYZE, BUFFERS) $sql" > "$O/$id.r$r.txt" 2>&1; fi
    t=$(grep -o 'Execution Time: [0-9.]*' "$O/$id.r$r.txt" | awk '{print $3}')
    [ -z "$t" ] && { echo "ERR $id"; cat "$O/$id.r$r.txt"; t=NaN; }
    ts+=("$t")
  done
  local s; s=$(printf '%s\n' "${ts[@]}" | sort -g)
  local med min max; med=$(echo "$s" | sed -n 3p); min=$(echo "$s" | sed -n 1p); max=$(echo "$s" | sed -n 5p)
  # buffers of the top node of the median-ish run (r3)
  local buf hit rd; buf=$(grep -m1 'Buffers:' "$O/$id.r3.txt")
  hit=$(echo "$buf" | grep -o 'hit=[0-9]*' | head -1 | cut -d= -f2); rd=$(echo "$buf" | grep -o 'read=[0-9]*' | head -1 | cut -d= -f2)
  local plan; plan=$(grep -E -o '(Seq Scan|Index Only Scan|Index Scan|Bitmap Heap Scan|Bitmap Index Scan|Incremental Sort|Sort|Limit|Insert|Hash Join|Nested Loop|Merge Join)( using [a-z_]+| on [a-z_]+)?|Sort Method: [a-z -]+|Rows Removed by Filter: [0-9]+' "$O/$id.r3.txt" | paste -sd ';' -)
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$id" "$desc" "$med" "$min" "$max" "${hit:-0}" "${rd:-0}" "$plan" >> "$SUM"
  echo "$id median=${med}ms ($desc)"
}

# ---- paged loop: every page 5x, report sum of medians ----
exloop() { # id desc pages sql_with___OFF__
  local id=$1 desc=$2 pages=$3 tpl=$4 pg tot=0 m
  for ((pg=0; pg<pages; pg++)); do
    ex "$id.p$pg" "$desc page $pg" 0 "${tpl//__OFF__/$((pg*1000))}" > /dev/null
    m=$(awk -F'\t' -v k="$id.p$pg" '$1==k{print $3}' "$SUM"); tot=$(echo "$tot + $m" | bc -l)
  done
  printf '%s\t%s\t%s\t\t\t\t\tsum of %d page medians\n' "$id.TOTAL" "$desc (all pages)" "$tot" "$pages" >> "$SUM"
  echo "$id TOTAL=${tot}ms over $pages pages"
}

q1() { P -At -c "$1"; }

# ---- inputs ----
HOTREG=$(q1 "select registry from lp_vault_positions group by 1 order by count(*) desc, 1 limit 1")
MEDREG=$(q1 "with g as (select registry, count(*) c from lp_vault_positions group by 1) select registry from g order by c, registry offset (select count(*)/2 from g) limit 1")
read -r HOTPR HOTPU HOTPN < <(q1 "select registry||' '||user_wallet||' '||event_count from lp_vault_positions order by event_count desc, registry, user_wallet limit 1")
read -r MEDPR MEDPU MEDPN < <(q1 "select registry||' '||user_wallet||' '||event_count from lp_vault_positions order by event_count, registry, user_wallet offset 50000 limit 1")
read -r P99R P99U P99N < <(q1 "select registry||' '||user_wallet||' '||event_count from lp_vault_positions order by event_count desc, registry, user_wallet offset 1000 limit 1")
HOTOPEN=$(q1 "select count(*) from lp_vault_positions where network='$N' and registry='$HOTREG' and (lp_shares>0 or onchain_lp_shares>0)")
MEDOPEN=$(q1 "select count(*) from lp_vault_positions where network='$N' and registry='$MEDREG' and (lp_shares>0 or onchain_lp_shares>0)")
ALLREG=$(q1 "select string_agg(quote_literal(registry), ',' order by registry) from (select distinct registry from lp_vault_positions) r")
ALLOPEN=$(q1 "select count(*) from lp_vault_positions where network='$N' and (lp_shares>0 or onchain_lp_shares>0)")
APPMKT=$(q1 "select market_slab from lp_vault_positions where registry='$HOTPR' and user_wallet='$HOTPU'")
{
  echo "hot registry $HOTREG open=$HOTOPEN ; median registry $MEDREG open=$MEDOPEN ; all open=$ALLOPEN"
  echo "hot position $HOTPR/$HOTPU events=$HOTPN ; p99 position events=$P99N ; median position events=$MEDPN"
} | tee "$O/inputs.txt"

EVCOLS='signature,ix_index,kind,slot,market_slab,lp_mint,collateral_atoms::text,lp_amount::text'
POSCOLS='network,registry,user_wallet,market_slab,lp_mint,lp_shares::text,pending_redeem_shares::text,cost_basis_atoms::text,realized_pnl_atoms::text,total_deposited_atoms::text,total_redeemed_atoms::text,basis_known,inconsistency,transfer_detected_slot,onchain_lp_shares::text,reconciled_slot,event_count,updated_slot'
J() { echo "SELECT coalesce(json_agg(_t), '[]')::text FROM ($1) _t"; }

# Q2 loadEvents  src/lpVault/store.ts:316-324 (recomputePosition after every touched user, backfill script)
loadev() { J "SELECT $EVCOLS FROM lp_vault_events WHERE network='$N' AND registry='$1' AND user_wallet='$2' ORDER BY slot, signature, ix_index LIMIT 1000 OFFSET $3"; }
ex Q2.p99 "loadEvents p99 position" 0 "$(loadev $P99R $P99U 0)"
ex Q2.med "loadEvents median position" 0 "$(loadev $MEDPR $MEDPU 0)"
exloop Q2.hot "loadEvents hot position" $(( HOTPN/1000 + 1 )) "$(loadev $HOTPR $HOTPU __OFF__)"

# Q3 loadPosition  src/lpVault/store.ts:339-345
ex Q3 "loadPosition" 0 "$(J "SELECT $POSCOLS FROM lp_vault_positions WHERE network='$N' AND registry='$HOTPR' AND user_wallet='$HOTPU'")"

# Q5 listOpenPositions  src/lpVault/store.ts:361-368 (skip path + reconcileOpenPositions/reconcileEach)
listopen() { J "SELECT $POSCOLS FROM lp_vault_positions WHERE network='$N' AND registry='$1' AND (lp_shares > 0 OR onchain_lp_shares > 0) ORDER BY user_wallet LIMIT 1000 OFFSET $2"; }
ex Q5.med "listOpenPositions median registry" 0 "$(listopen $MEDREG 0)"
exloop Q5.hot "listOpenPositions hot registry" $(( HOTOPEN/1000 + 1 )) "$(listopen $HOTREG __OFF__)"

# Q6 listOpenPositionsMany  src/lpVault/store.ts:384-392 (batched reconcile; <=100 registries per chunk -> all 60 in one)
many() { J "SELECT $POSCOLS FROM lp_vault_positions WHERE network='$N' AND registry IN ($ALLREG) AND (lp_shares > 0 OR onchain_lp_shares > 0) ORDER BY registry, user_wallet LIMIT 1000 OFFSET $1"; }
exloop Q6 "listOpenPositionsMany 60 registries" $(( ALLOPEN/1000 + 1 )) "$(many __OFF__)"

# Q7 loadEventsMany  src/lpVault/store.ts:421-432 (chunks of 100 open positions in listOpenPositionsMany order)
evmany() { # chunk_index offset
  local regs users
  regs=$(q1 "with c as (select registry, user_wallet from lp_vault_positions where network='$N' and (lp_shares>0 or onchain_lp_shares>0) order by registry, user_wallet limit 100 offset $(( $1*100 ))) select string_agg(distinct quote_literal(registry), ',') from c")
  users=$(q1 "with c as (select registry, user_wallet from lp_vault_positions where network='$N' and (lp_shares>0 or onchain_lp_shares>0) order by registry, user_wallet limit 100 offset $(( $1*100 ))) select string_agg(distinct quote_literal(user_wallet), ',') from c")
  J "SELECT registry,user_wallet,$EVCOLS FROM lp_vault_events WHERE network='$N' AND registry IN ($regs) AND user_wallet IN ($users) ORDER BY registry, user_wallet, slot, signature, ix_index LIMIT 1000 OFFSET $2"
}
NCH=$(( (ALLOPEN + 99) / 100 ))
echo "loadEventsMany chunks: $NCH" | tee -a "$O/inputs.txt"
# sample chunks spread over the whole order (hot registry first, long tail last)
for c in 0 $((NCH/4)) $((NCH/2)) $((3*NCH/4)) $((NCH-2)) $((NCH-1)); do
  ex "Q7.c$c.p0" "loadEventsMany chunk $c page 1" 0 "$(evmany $c 0)"
  ex "Q7.c$c.p1" "loadEventsMany chunk $c page 2" 0 "$(evmany $c 1000)"
done

# A1/A2 app: queryLpVaultPosition (percolator-launch feat/v22-app app/lib/indexer-db.ts:1007) and the
# PostgREST fallback (app/app/api/earn/[slab]/position/[wallet]/route.ts:82): same predicate, LIMIT 1.
APPCOLS='registry,market_slab,lp_shares::text,pending_redeem_shares::text,cost_basis_atoms::text,realized_pnl_atoms::text,basis_known,updated_slot::text'
ex A1.hit "app earn position (hit)" 0 "SELECT $APPCOLS FROM lp_vault_positions WHERE network='$N' AND market_slab='$APPMKT' AND user_wallet='$HOTPU' LIMIT 1"
ex A1.miss "app earn position (miss)" 0 "SELECT $APPCOLS FROM lp_vault_positions WHERE network='$N' AND market_slab='$APPMKT' AND user_wallet='nobody' LIMIT 1"

# Q1 upsertEvents  src/lpVault/store.ts:304-306: 3 rows (2 new legs + 1 already indexed), ignoreDuplicates
DUP=$(q1 "select row_to_json(e)::text from (select signature,ix_index,network,kind,program_id,market_slab,registry,user_wallet,lp_mint,collateral_atoms::text,lp_amount::text,domain,slot,block_time from lp_vault_events where registry='$HOTREG' order by slot desc limit 1) e")
NEW1="{\"signature\":\"new-sig-1\",\"ix_index\":0,\"network\":\"$N\",\"kind\":\"deposit\",\"program_id\":\"P\",\"market_slab\":\"m\",\"registry\":\"$HOTREG\",\"user_wallet\":\"$HOTPU\",\"lp_mint\":\"l\",\"collateral_atoms\":\"1000\",\"lp_amount\":\"5\",\"domain\":null,\"slot\":530000001,\"block_time\":null}"
NEW2=${NEW1//new-sig-1/new-sig-2}
EVINS="signature,ix_index,network,kind,program_id,market_slab,registry,user_wallet,lp_mint,collateral_atoms,lp_amount,domain,slot,block_time"
ex Q1 "upsertEvents 3 rows (1 dup)" 1 "INSERT INTO lp_vault_events ($EVINS) SELECT $EVINS FROM json_populate_recordset(NULL::lp_vault_events, '[$NEW1,$NEW2,$DUP]') ON CONFLICT (signature, ix_index) DO NOTHING"

# Q4 writePosition  src/lpVault/store.ts:351-353 and Q8 writePositions (500 rows)  src/lpVault/store.ts:456-458
PCOLS='network,registry,user_wallet,market_slab,lp_mint,lp_shares,pending_redeem_shares,cost_basis_atoms,realized_pnl_atoms,total_deposited_atoms,total_redeemed_atoms,basis_known,inconsistency,transfer_detected_slot,onchain_lp_shares,reconciled_slot,event_count,updated_slot,updated_at'
SETS=$(echo "$PCOLS" | tr ',' '\n' | awk '{printf "%s%s = EXCLUDED.%s", (NR>1?", ":""), $1, $1}')
ROWS1=$(q1 "select json_agg(p)::text from (select * from lp_vault_positions where registry='$HOTPR' and user_wallet='$HOTPU') p")
ROWS500=$(q1 "select json_agg(p)::text from (select * from lp_vault_positions where network='$N' and (lp_shares>0 or onchain_lp_shares>0) order by registry, user_wallet limit 500 offset 30000) p")
upsertpos() { echo "INSERT INTO lp_vault_positions ($PCOLS) SELECT $PCOLS FROM json_populate_recordset(NULL::lp_vault_positions, '$1') ON CONFLICT (network, registry, user_wallet) DO UPDATE SET $SETS"; }
ex Q4 "writePosition 1 row" 1 "$(upsertpos "$ROWS1")"
ex Q8 "writePositions 500 rows" 1 "$(upsertpos "$ROWS500")"

echo; column -t -s $'\t' "$SUM" | cut -c1-220
