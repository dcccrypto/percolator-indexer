-- writePosition shape (src/lpVault/store.ts:351-353): upsert of an EXISTING position (the common case: every
-- touch and every reconcile rewrites the row), all payload columns SET from EXCLUDED as PostgREST does.
-- lp_shares / onchain_lp_shares flip between 0 and >0 on ~10 % of writes (open <-> closed).
\set k random(0, 99999)
INSERT INTO lp_vault_positions (network, registry, user_wallet, market_slab, lp_mint, lp_shares, pending_redeem_shares,
  cost_basis_atoms, realized_pnl_atoms, total_deposited_atoms, total_redeemed_atoms, basis_known, inconsistency,
  transfer_detected_slot, onchain_lp_shares, reconciled_slot, event_count, updated_slot, updated_at)
SELECT network, registry, user_wallet, market_slab, lp_mint,
       CASE WHEN random() < 0.1 THEN 0 ELSE lp_shares + 1 END, pending_redeem_shares,
       cost_basis_atoms, realized_pnl_atoms, total_deposited_atoms + 1, total_redeemed_atoms, basis_known, inconsistency,
       transfer_detected_slot, onchain_lp_shares, 530000000, event_count + 1, 530000000, now()
FROM lp_vault_positions p JOIN lp_vault_positions_keys kk USING (network, registry, user_wallet) WHERE kk.k = :k
ON CONFLICT (network, registry, user_wallet) DO UPDATE SET
  market_slab = EXCLUDED.market_slab, lp_mint = EXCLUDED.lp_mint, lp_shares = EXCLUDED.lp_shares,
  pending_redeem_shares = EXCLUDED.pending_redeem_shares, cost_basis_atoms = EXCLUDED.cost_basis_atoms,
  realized_pnl_atoms = EXCLUDED.realized_pnl_atoms, total_deposited_atoms = EXCLUDED.total_deposited_atoms,
  total_redeemed_atoms = EXCLUDED.total_redeemed_atoms, basis_known = EXCLUDED.basis_known,
  inconsistency = EXCLUDED.inconsistency, transfer_detected_slot = EXCLUDED.transfer_detected_slot,
  onchain_lp_shares = EXCLUDED.onchain_lp_shares, reconciled_slot = EXCLUDED.reconciled_slot,
  event_count = EXCLUDED.event_count, updated_slot = EXCLUDED.updated_slot, updated_at = EXCLUDED.updated_at;
