-- 71 markets + :N trades shaped like the indexer writes, plus 10 edge rows (tx_signature 'edge-*').
-- created_at avoids +-30 min bands around the 24 h (volume_24h_by_slab) and 30 d (cleanup_old_trades(30))
-- cut-offs, so the before/after function outputs cannot differ just because the clock moved.
\set ON_ERROR_STOP on
INSERT INTO markets (slab_address, mint_address, deployer, network)
SELECT 'slab' || lpad(g::text, 40, '0'), 'mint' || g, 'deployer' || (g % 5), 'devnet'
FROM generate_series(1, 71) g
ON CONFLICT DO NOTHING;

INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature, asset_index, leg_index,
                    is_liquidation, network, created_at, size_provenance)
SELECT 'slab' || lpad((1 + (g % 71))::text, 40, '0'),
       'trader' || lpad((g::bigint * 7919 % 5000)::text, 40, '0'),
       CASE WHEN g % 100 = 0 THEN NULL WHEN g % 2 = 0 THEN 'long' ELSE 'short' END,
       CASE WHEN g % 100 = 0 THEN NULL ELSE (g % 100000) * 1000 + 1 END,
       CASE WHEN g % 100 = 0 THEN NULL ELSE 1000000 + (g % 977) * 1013 END,
       (g % 50)::numeric / 7,
       encode(sha256(int8send(g / 3)), 'hex') || 'x' || (g / 3),
       CASE WHEN g % 10 = 0 THEN (g / 10) % 8 ELSE 0 END,
       g % 3,
       g % 100 = 0,
       'devnet',
       now() - make_interval(secs => s),
       CASE WHEN g % 100 = 0 THEN NULL WHEN g % 4 = 0 THEN 'legacy_unverified' ELSE 'matcher_exact' END
FROM (SELECT g, CASE WHEN (g % 5184000) BETWEEN 84600 AND 88200 OR (g % 5184000) BETWEEN 2590200 AND 2593800
                     THEN (g % 5184000) + 7200 ELSE (g % 5184000) END AS s
      FROM generate_series(1, :N) g) q;

-- Every value a SMALLINT column can hold at its edges (the only values that can exist before the ALTER).
INSERT INTO trades (slab_address, trader, side, size, price, tx_signature, asset_index, leg_index, network, created_at, size_provenance)
SELECT 'slab' || lpad('7', 40, '0'), 'edgetrader', 'long', 1000 + v, 1000000, 'edge-' || v, v, 0, 'devnet',
       now() - interval '2 hours', 'matcher_exact'
FROM unnest(ARRAY[-32768, -32767, -1, 0, 1, 7, 255, 256, 32766, 32767]) v;
