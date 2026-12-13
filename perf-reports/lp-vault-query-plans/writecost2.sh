#!/bin/bash
# Deterministic write cost per index variant: EXPLAIN (ANALYZE, BUFFERS, WAL) of a fixed write, BEGIN .. ROLLBACK, 5 reps.
# WAL bytes and buffer touches do not depend on host load; the ms median does (load 15-40 here), so read ms as a ratio
# within one interleaved round only.
#   writecost2.sh <outfile>
#   EV: 30,000 new events in one INSERT .. ON CONFLICT DO NOTHING (Zipf registries, real wallets): = 10,000 upsertEvents calls of 3 rows
#   PO: 5,000 existing positions upserted (all columns SET, lp_shares changed) = 10 writePositions chunks of 500
set -uo pipefail
export LC_ALL=C
H=$(cd "$(dirname "$0")" && pwd)
OUT=${1:?out}
P() { "$H/psqlw" -v ON_ERROR_STOP=1 -q "$@" < /dev/null; }
EV="INSERT INTO lp_vault_events (signature, ix_index, network, kind, program_id, market_slab, registry, user_wallet, lp_mint, collateral_atoms, lp_amount, domain, slot, block_time)
SELECT md5(g::text||'wc')||md5('wc'||g)||substr(md5(g::text),1,24), 0, 'devnet', 'deposit', 'P', p.market_slab, p.registry, p.user_wallet, 'l', 1000, 5, NULL, 531000000 + g, now()
FROM generate_series(0, 29999) g JOIN lp_vault_positions_keys k ON k.k = (g * 7919) % 100000 JOIN lp_vault_positions p USING (network, registry, user_wallet)
ON CONFLICT (signature, ix_index) DO NOTHING"
PO="INSERT INTO lp_vault_positions (network, registry, user_wallet, market_slab, lp_mint, lp_shares, pending_redeem_shares, cost_basis_atoms, realized_pnl_atoms, total_deposited_atoms, total_redeemed_atoms, basis_known, inconsistency, transfer_detected_slot, onchain_lp_shares, reconciled_slot, event_count, updated_slot, updated_at)
SELECT network, registry, user_wallet, market_slab, lp_mint, CASE WHEN k.k % 10 = 0 THEN 0 ELSE lp_shares + 1 END, pending_redeem_shares, cost_basis_atoms, realized_pnl_atoms, total_deposited_atoms + 1, total_redeemed_atoms, basis_known, inconsistency, transfer_detected_slot, onchain_lp_shares, 530000000, event_count + 1, 530000000, now()
FROM lp_vault_positions_keys k JOIN lp_vault_positions p USING (network, registry, user_wallet) WHERE k.k % 20 = 3
ON CONFLICT (network, registry, user_wallet) DO UPDATE SET market_slab = EXCLUDED.market_slab, lp_mint = EXCLUDED.lp_mint, lp_shares = EXCLUDED.lp_shares, pending_redeem_shares = EXCLUDED.pending_redeem_shares, cost_basis_atoms = EXCLUDED.cost_basis_atoms, realized_pnl_atoms = EXCLUDED.realized_pnl_atoms, total_deposited_atoms = EXCLUDED.total_deposited_atoms, total_redeemed_atoms = EXCLUDED.total_redeemed_atoms, basis_known = EXCLUDED.basis_known, inconsistency = EXCLUDED.inconsistency, transfer_detected_slot = EXCLUDED.transfer_detected_slot, onchain_lp_shares = EXCLUDED.onchain_lp_shares, reconciled_slot = EXCLUDED.reconciled_slot, event_count = EXCLUDED.event_count, updated_slot = EXCLUDED.updated_slot, updated_at = EXCLUDED.updated_at"

printf 'round\tstmt\tvariant\texec_ms\twal_bytes\twal_records\tshared_hit\tshared_dirtied\n' > "$OUT"
one() { # round stmt variant sql
  local f; f=$(mktemp)
  P -c "BEGIN" -c "EXPLAIN (ANALYZE, BUFFERS, WAL) $4" -c "ROLLBACK" > "$f" 2>&1
  local ms wb wr hit dirt top
  ms=$(grep -o 'Execution Time: [0-9.]*' "$f" | awk '{print $3}')
  # first Buffers:/WAL: lines belong to the top node (Insert)
  local b w; b=$(grep -m1 'Buffers:' "$f"); w=$(grep -m1 'WAL:' "$f")
  wb=$(echo "$w" | grep -o 'bytes=[0-9]*' | cut -d= -f2); wr=$(echo "$w" | grep -o 'records=[0-9]*' | cut -d= -f2)
  hit=$(echo "$b" | grep -o 'hit=[0-9]*' | cut -d= -f2); dirt=$(echo "$b" | grep -o 'dirtied=[0-9]*' | cut -d= -f2)
  [ -z "$ms" ] && cat "$f"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$ms" "$wb" "$wr" "$hit" "$dirt" | tee -a "$OUT"
  mv "$f" "$(dirname "$OUT")/wc2.$1.$2.$3.txt"
}
# variants interleaved per round; index DDL is applied once per variant block (outside the timed statement)
for r in 1 2 3; do
  one $r EV base "$EV"
  P -c "DROP INDEX idx_lp_vault_events_position"
  one $r EV noE "$EV"
  P -c "CREATE INDEX idx_lp_vault_events_position ON lp_vault_events (network, registry, user_wallet, slot)" -c "CREATE INDEX idx_lpve_e1 ON lp_vault_events (network, registry, user_wallet, slot, signature, ix_index)"
  one $r EV +E1 "$EV"
  P -c "DROP INDEX idx_lpve_e1"
  one $r PO base "$PO"
  P -c "DROP INDEX idx_lp_vault_positions_market_user"
  one $r PO noMU "$PO"
  P -c "CREATE INDEX idx_lp_vault_positions_market_user ON lp_vault_positions (network, market_slab, user_wallet)" -c "CREATE INDEX idx_lpvp_open ON lp_vault_positions (network, registry, user_wallet) WHERE (lp_shares > 0 OR onchain_lp_shares > 0)"
  one $r PO +P1 "$PO"
  P -c "DROP INDEX idx_lpvp_open"
done
