-- Row-level fingerprint of everything that reads trades.asset_index (or trades at all).
-- Probe rows written by the load loops (trader = 'probe') are excluded. One "name|..." line per check.
\set ON_ERROR_STOP on
\pset format unaligned
\pset tuples_only on
\pset fieldsep '|'
SET TimeZone = 'UTC';
SELECT 'col_type', format_type(atttypid, atttypmod), attnum FROM pg_attribute WHERE attrelid = 'public.trades'::regclass AND attname = 'asset_index';
-- whole table, explicit column list (column order may change in the shadow rollout)
SELECT 'trades_all', count(*), md5(string_agg(concat_ws('|', id, slab_address, trader, side, size, price, fee, tx_signature,
       asset_index, leg_index, is_liquidation, network, created_at, size_provenance), E'\n' ORDER BY id))
FROM trades WHERE trader <> 'probe';
SELECT 'asset_hist', string_agg(asset_index || ':' || c, ',' ORDER BY asset_index) FROM (SELECT asset_index, count(*) c FROM trades WHERE trader <> 'probe' GROUP BY 1) s;
SELECT 'asset_minmax', min(asset_index), max(asset_index) FROM trades WHERE trader <> 'probe';
-- edge rows exactly as PostgREST serialises them (json_agg over the storedLegs.ts:66 select list)
SELECT 'edge_json', json_agg(t ORDER BY t.asset_index) FROM (SELECT tx_signature, slab_address, asset_index, leg_index, trader, side, size, is_liquidation
  FROM trades WHERE tx_signature LIKE 'edge-%') t;
SELECT 'edge_json_types', string_agg(DISTINCT json_typeof(row_to_json(t)->'asset_index'), ',') FROM (SELECT asset_index FROM trades WHERE trader <> 'probe') t;
-- dependent objects: the view, the two functions
SELECT 'view_markets_with_stats', count(*), md5(string_agg(v::text, E'\n' ORDER BY v.slab_address)) FROM markets_with_stats v;
SELECT 'fn_volume_24h_by_slab', count(*), md5(string_agg(f::text, E'\n' ORDER BY f.slab_address)) FROM volume_24h_by_slab('devnet') f;
BEGIN;
SELECT cleanup_old_trades(30);
SELECT 'fn_cleanup_old_trades_30_left', count(*), md5(string_agg(id::text, ',' ORDER BY id)) FROM trades WHERE trader <> 'probe';
ROLLBACK;
-- index paths that use asset_index, forced onto the index
SET enable_seqscan = off;
-- traderNetPosition.ts:84-92 (position lookup cover index), every (trader, slab, asset) of 40 traders
SELECT 'q_trader_net_position', count(*), md5(string_agg(concat_ws('|', side, size, is_liquidation, created_at, tx_signature), E'\n' ORDER BY id))
FROM trades WHERE trader IN (SELECT 'trader' || lpad((k * 125)::text, 40, '0') FROM generate_series(0, 39) k) AND trader <> 'probe'
  AND slab_address = slab_address AND asset_index BETWEEN -32768 AND 65535 AND network = 'devnet';
EXPLAIN (COSTS OFF) SELECT side, size, is_liquidation, created_at, tx_signature FROM trades
  WHERE trader = 'trader0000000000000000000000000000000000000125' AND slab_address = 'slab0000000000000000000000000000000000000007'
  AND asset_index = 3 AND network = 'devnet' AND tx_signature <> 'x' ORDER BY id LIMIT 1000;
-- dedupe key lookups (uq_trades_sig_asset_leg), all edge rows + 3000 sampled keys
SELECT 'q_uq_key_lookup', count(*), md5(string_agg(t.id::text, ',' ORDER BY t.id))
FROM (SELECT tx_signature s, asset_index a, leg_index l FROM trades WHERE tx_signature LIKE 'edge-%'
      UNION ALL SELECT encode(sha256(int8send(k)), 'hex') || 'x' || k, 0, 1 FROM generate_series(1, 300000, 100) k) k
JOIN trades t ON t.tx_signature = k.s AND t.asset_index = k.a AND t.leg_index = k.l;
EXPLAIN (COSTS OFF) SELECT id FROM trades WHERE tx_signature = 'edge-1' AND asset_index = 1 AND leg_index = 0;
RESET enable_seqscan;
-- ON CONFLICT on the writer's target (insertTradeRow.ts:216) still finds the edge rows: 0 inserted
BEGIN;
WITH ins AS (INSERT INTO trades (slab_address, trader, tx_signature, asset_index, leg_index)
  SELECT slab_address, 'probe', tx_signature, asset_index, leg_index FROM trades WHERE tx_signature LIKE 'edge-%'
  ON CONFLICT (tx_signature, asset_index, leg_index) DO NOTHING RETURNING 1)
SELECT 'onconflict_dup_inserted', count(*) FROM ins;
ROLLBACK;
