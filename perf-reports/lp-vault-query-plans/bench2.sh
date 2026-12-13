#!/bin/bash
# Fix candidates for the paged reads that bench.sh shows growing per page (OFFSET re-reads every earlier row).
#   bench2.sh <outdir> <variant>
#   variant base : schema as migrated, keyset forms of loadEvents / listOpenPositions / listOpenPositionsMany
#   variant E1   : + idx (network, registry, user_wallet, slot, signature, ix_index) on events (full ORDER BY key),
#                  OFFSET and keyset forms of loadEvents + loadEventsMany sample chunks
#   variant P1   : + partial idx (network, registry, user_wallet) WHERE lp_shares > 0 OR onchain_lp_shares > 0,
#                  OFFSET and keyset forms of listOpenPositions / listOpenPositionsMany
# The index is created before and dropped after the variant (cluster returns to the migrated schema).
set -uo pipefail
export LC_ALL=C
H=$(cd "$(dirname "$0")" && pwd)
O=${1:?outdir}; V=${2:?variant}; mkdir -p "$O"
P() { "$H/psqlw" -v ON_ERROR_STOP=1 "$@" < /dev/null; }
N=devnet
SUM="$O/summary.tsv"
[ -f "$SUM" ] || printf 'id\tdesc\tmedian_ms\tmin_ms\tmax_ms\tshared_hit\tshared_read\tplan\n' > "$SUM"
q1() { P -At -c "$1"; }

ex() { # id desc sql
  local id=$1 desc=$2 sql=$3 r t ts=()
  for r in 1 2 3 4 5; do
    P -c "EXPLAIN (ANALYZE, BUFFERS) $sql" > "$O/$id.r$r.txt" 2>&1
    t=$(grep -o 'Execution Time: [0-9.]*' "$O/$id.r$r.txt" | awk '{print $3}')
    [ -z "$t" ] && { echo "ERR $id"; cat "$O/$id.r$r.txt"; t=NaN; }
    ts+=("$t")
  done
  local s med min max buf hit rd plan
  s=$(printf '%s\n' "${ts[@]}" | sort -g); med=$(echo "$s" | sed -n 3p); min=$(echo "$s" | sed -n 1p); max=$(echo "$s" | sed -n 5p)
  buf=$(grep -m1 'Buffers:' "$O/$id.r3.txt")
  hit=$(echo "$buf" | grep -o 'hit=[0-9]*' | head -1 | cut -d= -f2); rd=$(echo "$buf" | grep -o 'read=[0-9]*' | head -1 | cut -d= -f2)
  plan=$(grep -E -o '(Seq Scan|Index Only Scan|Index Scan|Bitmap Heap Scan|Incremental Sort|Sort|Limit)( using [a-z_0-9]+| on [a-z_]+)?|Sort Method: [a-z -]+|Rows Removed by Filter: [0-9]+' "$O/$id.r3.txt" | paste -sd ';' -)
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$id" "$desc" "$med" "$min" "$max" "${hit:-0}" "${rd:-0}" "$plan" >> "$SUM"
}
# loop over pages; $3 = newline-separated per-page substitutions for __X__
exloop() { # id desc subs template
  local id=$1 desc=$2 subs=$3 tpl=$4 pg=0 tot=0 m bt=0 x
  while IFS= read -r x; do
    ex "$id.p$pg" "$desc page $pg" "${tpl//__X__/$x}"
    m=$(awk -F'\t' -v k="$id.p$pg" '$1==k{print $3}' "$SUM"); tot=$(echo "$tot + $m" | bc -l)
    m=$(awk -F'\t' -v k="$id.p$pg" '$1==k{print $6+$7}' "$SUM"); bt=$((bt + m))
    pg=$((pg+1))
  done <<< "$subs"
  printf '%s\t%s\t%s\t\t\t%s\t\tsum of %d page medians\n' "$id.TOTAL" "$desc (all pages)" "$tot" "$bt" "$pg" >> "$SUM"
  echo "$id TOTAL=${tot}ms buffers=$bt over $pg pages ($(uptime | sed 's/.*averages: //'))"
}
J() { echo "SELECT coalesce(json_agg(_t), '[]')::text FROM ($1) _t"; }
EVCOLS='signature,ix_index,kind,slot,market_slab,lp_mint,collateral_atoms::text,lp_amount::text'
POSCOLS='network,registry,user_wallet,market_slab,lp_mint,lp_shares::text,pending_redeem_shares::text,cost_basis_atoms::text,realized_pnl_atoms::text,total_deposited_atoms::text,total_redeemed_atoms::text,basis_known,inconsistency,transfer_detected_slot,onchain_lp_shares::text,reconciled_slot,event_count,updated_slot'
OPEN="(lp_shares > 0 OR onchain_lp_shares > 0)"

HOTREG=$(q1 "select registry from lp_vault_positions group by 1 order by count(*) desc, 1 limit 1")
read -r HOTPR HOTPU HOTPN < <(q1 "select registry||' '||user_wallet||' '||event_count from lp_vault_positions order by event_count desc, registry, user_wallet limit 1")
HOTOPEN=$(q1 "select count(*) from lp_vault_positions where network='$N' and registry='$HOTREG' and $OPEN")
ALLREG=$(q1 "select string_agg(quote_literal(registry), ',' order by registry) from (select distinct registry from lp_vault_positions) r")
ALLOPEN=$(q1 "select count(*) from lp_vault_positions where network='$N' and $OPEN")
offs() { seq 0 1000 $(( $1 / 1000 * 1000 )); }   # OFFSETs of every page incl. the final short/empty one

# keyset start predicates: page 0 = TRUE, page k = strictly after row k*1000 of the sorted set
EVKEYS=$( { echo TRUE; q1 "select format('(slot, signature, ix_index) > (%s, %L, %s)', slot, signature, ix_index) from (select slot, signature, ix_index, row_number() over (order by slot, signature, ix_index) rn from lp_vault_events where network='$N' and registry='$HOTPR' and user_wallet='$HOTPU') x where rn % 1000 = 0 order by rn"; } )
P5KEYS=$( { echo TRUE; q1 "select format('user_wallet > %L', user_wallet) from (select user_wallet, row_number() over (order by user_wallet) rn from lp_vault_positions where network='$N' and registry='$HOTREG' and $OPEN) x where rn % 1000 = 0 order by rn"; } )
P6KEYS=$( { echo TRUE; q1 "select format('(registry, user_wallet) > (%L, %L)', registry, user_wallet) from (select registry, user_wallet, row_number() over (order by registry, user_wallet) rn from lp_vault_positions where network='$N' and registry in ($ALLREG) and $OPEN) x where rn % 1000 = 0 order by rn"; } )

EVOFF=$(J "SELECT $EVCOLS FROM lp_vault_events WHERE network='$N' AND registry='$HOTPR' AND user_wallet='$HOTPU' ORDER BY slot, signature, ix_index LIMIT 1000 OFFSET __X__")
EVKEY=$(J "SELECT $EVCOLS FROM lp_vault_events WHERE network='$N' AND registry='$HOTPR' AND user_wallet='$HOTPU' AND __X__ ORDER BY slot, signature, ix_index LIMIT 1000")
P5OFF=$(J "SELECT $POSCOLS FROM lp_vault_positions WHERE network='$N' AND registry='$HOTREG' AND $OPEN ORDER BY user_wallet LIMIT 1000 OFFSET __X__")
P5KEY=$(J "SELECT $POSCOLS FROM lp_vault_positions WHERE network='$N' AND registry='$HOTREG' AND $OPEN AND __X__ ORDER BY user_wallet LIMIT 1000")
P6OFF=$(J "SELECT $POSCOLS FROM lp_vault_positions WHERE network='$N' AND registry IN ($ALLREG) AND $OPEN ORDER BY registry, user_wallet LIMIT 1000 OFFSET __X__")
P6KEY=$(J "SELECT $POSCOLS FROM lp_vault_positions WHERE network='$N' AND registry IN ($ALLREG) AND $OPEN AND __X__ ORDER BY registry, user_wallet LIMIT 1000")

case $V in
  base)
    exloop K2 "loadEvents hot keyset" "$EVKEYS" "$EVKEY"
    exloop K5 "listOpenPositions hot keyset" "$P5KEYS" "$P5KEY"
    exloop K6 "listOpenPositionsMany keyset" "$P6KEYS" "$P6KEY"
    ;;
  E1)
    P -c "CREATE INDEX idx_lpve_e1 ON lp_vault_events (network, registry, user_wallet, slot, signature, ix_index)" -c "ANALYZE lp_vault_events"
    q1 "select pg_size_pretty(pg_relation_size('idx_lpve_e1'))" | sed 's/^/E1 size /' | tee "$O/E1-size.txt"
    exloop E1.Q2 "loadEvents hot OFFSET +E1" "$(offs $HOTPN)" "$EVOFF"
    exloop E1.K2 "loadEvents hot keyset +E1" "$EVKEYS" "$EVKEY"
    P -c "DROP INDEX idx_lpve_e1" -c "ANALYZE lp_vault_events"
    ;;
  P1)
    P -c "CREATE INDEX idx_lpvp_open ON lp_vault_positions (network, registry, user_wallet) WHERE $OPEN" -c "ANALYZE lp_vault_positions"
    q1 "select pg_size_pretty(pg_relation_size('idx_lpvp_open'))" | sed 's/^/P1 size /' | tee "$O/P1-size.txt"
    exloop P1.Q5 "listOpenPositions hot OFFSET +P1" "$(offs $HOTOPEN)" "$P5OFF"
    exloop P1.K5 "listOpenPositions hot keyset +P1" "$P5KEYS" "$P5KEY"
    exloop P1.Q6 "listOpenPositionsMany OFFSET +P1" "$(offs $ALLOPEN)" "$P6OFF"
    exloop P1.K6 "listOpenPositionsMany keyset +P1" "$P6KEYS" "$P6KEY"
    P -c "DROP INDEX idx_lpvp_open" -c "ANALYZE lp_vault_positions"
    ;;
esac
