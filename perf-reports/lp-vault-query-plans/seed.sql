-- Seed lp_vault_events (~1M) and lp_vault_positions (100k) with a hot-registry skew.
--   60 registries (devnet has 55-71 v2.2 vaults), Zipf s=1.3 share of positions:
--   top 1 ~34 %, top 3 ~57 % of positions.
--   80k wallets, weighted (1/j^0.8) sampling without replacement per registry, so the
--   same few wallets sit in many vaults (as market makers do).
--   events per position: truncated Pareto (alpha ~1.1, cap 5000 before scaling), scaled to ~1M total.
--   Events are inserted in slot order (heap order = arrival order, all vaults interleaved),
--   so one position's history is scattered over the heap as it is in production.
-- Deterministic: setseed.
\set ON_ERROR_STOP on
SELECT setseed(0.1213);

DROP TABLE IF EXISTS s_reg, s_wallet, s_pos;
CREATE UNLOGGED TABLE s_reg AS
SELECT i,
       substr(md5('reg'||i)||md5('r2'||i), 1, 44) AS registry,
       substr(md5('mkt'||i)||md5('m2'||i), 1, 44) AS market,
       substr(md5('lpm'||i)||md5('l2'||i), 1, 44) AS lp_mint,
       1.0/power(i, 1.3) AS w
FROM generate_series(1, 60) i;
ALTER TABLE s_reg ADD COLUMN n int;
UPDATE s_reg SET n = greatest(5, round(100000 * w / (SELECT sum(w) FROM s_reg)));
-- make it exactly 100k on the hottest registry
UPDATE s_reg SET n = n + (100000 - (SELECT sum(n) FROM s_reg)) WHERE i = 1;

CREATE UNLOGGED TABLE s_wallet AS
SELECT j, substr(md5('w'||j)||md5('w2'||j), 1, 44) AS wallet, 1.0/power(j, 0.8) AS wt
FROM generate_series(1, 80000) j;

CREATE UNLOGGED TABLE s_pos AS
SELECT r.i AS ri, r.registry, r.market, r.lp_mint, x.wallet
FROM s_reg r
CROSS JOIN LATERAL (
  SELECT wallet FROM s_wallet ORDER BY -ln(random())/wt LIMIT r.n
) x;
ALTER TABLE s_pos ADD COLUMN raw int, ADD COLUMN ne int;
UPDATE s_pos SET raw = least(5000, floor(1/power(random(), 0.9)))::int;
UPDATE s_pos SET ne = greatest(1, round(raw * 1000000.0 / (SELECT sum(raw) FROM s_pos)))::int;

-- events: one row per (position, k); first event of a position is a deposit.
INSERT INTO lp_vault_events
  (signature, ix_index, network, kind, program_id, market_slab, registry, user_wallet, lp_mint,
   collateral_atoms, lp_amount, domain, slot, block_time, created_at)
SELECT sig, ixi, 'devnet', kind, 'PROGRAMxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx',
       CASE WHEN kind IN ('request_redeem','cancel_redeem') THEN NULL ELSE market END,
       registry, wallet, lp_mint, coll, lpa, NULL, slot,
       to_timestamp(1700000000 + (slot - 400000000) * 0.4),
       to_timestamp(1700000000 + (slot - 400000000) * 0.4)
FROM (
  SELECT md5(p.wallet||p.registry||k)||md5(k||p.registry||p.wallet)||substr(md5(k::text||p.wallet),1,24) AS sig,
         CASE WHEN random() < 0.85 THEN 0 ELSE 1000 + floor(random()*3)::int END AS ixi,
         CASE WHEN k = 1 THEN 'deposit'
              ELSE (ARRAY['deposit','deposit','deposit','deposit','deposit','request_redeem','request_redeem',
                          'execute_redeem','execute_redeem','cancel_redeem'])[1 + floor(random()*10)::int] END AS kind,
         p.market, p.registry, p.wallet, p.lp_mint,
         floor(random()*1e10)::numeric AS coll,
         CASE WHEN random() < 0.01 THEN NULL ELSE floor(random()*1e12)::numeric END AS lpa,
         400000000 + floor(random()*130000000)::bigint AS slot
  FROM s_pos p, generate_series(1, p.ne) k
) e
ORDER BY slot;

-- positions: the fold result; ~65 % open by indexed shares, ~70 % reconciled; random heap order
-- (rows are rewritten by upsert on every touch and reconcile).
INSERT INTO lp_vault_positions
  (network, registry, user_wallet, market_slab, lp_mint, lp_shares, pending_redeem_shares, cost_basis_atoms,
   realized_pnl_atoms, total_deposited_atoms, total_redeemed_atoms, basis_known, inconsistency,
   transfer_detected_slot, onchain_lp_shares, reconciled_slot, event_count, updated_slot, updated_at)
SELECT 'devnet', registry, wallet, market, lp_mint,
       CASE WHEN o THEN floor(random()*1e12) ELSE 0 END,
       CASE WHEN o AND random() < 0.1 THEN floor(random()*1e9) ELSE 0 END,
       CASE WHEN o THEN floor(random()*1e10) ELSE 0 END,
       floor((random()-0.5)*1e9),
       floor(random()*1e11), floor(random()*1e11),
       random() < 0.97, NULL, NULL,
       CASE WHEN rec THEN (CASE WHEN o THEN floor(random()*1e12) ELSE 0 END) END,
       CASE WHEN rec THEN 520000000 + floor(random()*1e7)::bigint END,
       ne, 529000000, now()
FROM (SELECT *, random() < 0.65 AS o, random() < 0.70 AS rec FROM s_pos ORDER BY random()) q;

VACUUM ANALYZE lp_vault_events;
VACUUM ANALYZE lp_vault_positions;

SELECT 'events' t, count(*) FROM lp_vault_events
UNION ALL SELECT 'positions', count(*) FROM lp_vault_positions
UNION ALL SELECT 'open', count(*) FROM lp_vault_positions WHERE lp_shares > 0 OR onchain_lp_shares > 0;
SELECT registry, count(*) pos, sum(event_count) ev FROM lp_vault_positions GROUP BY 1 ORDER BY 2 DESC LIMIT 5;
SELECT max(event_count) maxev, percentile_cont(0.5) within group (order by event_count) med FROM lp_vault_positions;
SELECT pg_size_pretty(pg_relation_size(c.oid)) sz, c.relname FROM pg_class c
 WHERE relname LIKE 'lp_vault%' OR relname LIKE 'idx_lp_vault%' ORDER BY 2;
