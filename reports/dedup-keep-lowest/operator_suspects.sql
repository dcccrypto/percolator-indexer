-- operator_suspects.sql — READ-ONLY count of trades rows that the 20260903 dedup left
-- wrong or doubled. Writes nothing. Uses only columns present since the v17 baseline,
-- so it runs on the current schema too. Tested only on the scratch replay DB; it has NOT
-- been run on any live DB.
--
-- S1  bug-1 leftovers: one fill stored twice under two leg_index values (#195 webhook
--     renumbering, or the D-class cross-slab key collision). Step 1 cannot see these:
--     the keys differ. Both rows are still counted in volume. Two genuine identical legs
--     of one tx would also match, so read the before-#197 subset as the bug count.
-- S2  price 0 on a real fill (poll/webhook slab read failed; whoever wrote first won
--     at ON CONFLICT time).
-- S3  stream x1e6 price (Atlas stream stored raw e6 until #204, 2026-09-28): price more
--     than 1000x the slab's median fill price. Misses slabs whose median is itself x1e6
--     (mostly-stream slabs); per-lot prices from before #277 can also match.
-- S4  NULL-signature rows: each one is a step-1 survivor chosen by lowest UUID (random)
--     and may stand for a different fill that was deleted.
BEGIN TRANSACTION READ ONLY;
SET LOCAL statement_timeout = '120s';

WITH fills AS (
  SELECT id, slab_address, trader, side, size, price, tx_signature, asset_index,
         leg_index, created_at
  FROM trades
  WHERE is_liquidation = false
),
dup_groups AS (               -- S1
  SELECT tx_signature, slab_address, asset_index, trader, side, size,
         count(*) AS n, count(DISTINCT price) AS n_prices,
         bool_or(price = 0) AS has_price0
  FROM fills
  WHERE tx_signature IS NOT NULL
  GROUP BY tx_signature, slab_address, asset_index, trader, side, size
  HAVING count(DISTINCT leg_index) > 1
),
slab_median AS (
  SELECT slab_address, percentile_cont(0.5) WITHIN GROUP (ORDER BY price) AS med
  FROM fills WHERE price > 0 GROUP BY slab_address
)
SELECT 'S1_same_fill_two_leg_index_groups'      AS check, count(*)::bigint AS n FROM dup_groups
UNION ALL
SELECT 'S1_extra_rows_in_volume',               coalesce(sum(n - 1), 0)::bigint FROM dup_groups
UNION ALL
SELECT 'S1_groups_rows_disagree_on_price',      count(*) FILTER (WHERE n_prices > 1 OR has_price0) FROM dup_groups
UNION ALL
SELECT 'S1_groups_before_197_deploy_2026_09_03', count(*) FROM dup_groups g
  WHERE EXISTS (SELECT 1 FROM trades t WHERE t.tx_signature = g.tx_signature AND t.created_at < timestamptz '2026-09-03 00:00Z')
UNION ALL
SELECT 'S1_groups_with_liq_marker_in_tx',       count(*) FROM dup_groups g
  WHERE EXISTS (SELECT 1 FROM trades m WHERE m.tx_signature = g.tx_signature AND m.is_liquidation)
UNION ALL
SELECT 'S2_fill_price_zero',                    count(*) FROM fills WHERE price = 0
UNION ALL
SELECT 'S3_fill_price_gt_1000x_slab_median',    count(*) FROM fills f JOIN slab_median m USING (slab_address)
  WHERE f.price > 1000 * m.med
UNION ALL
SELECT 'S3_of_which_before_2026_09_29',         count(*) FROM fills f JOIN slab_median m USING (slab_address)
  WHERE f.price > 1000 * m.med AND f.created_at < timestamptz '2026-09-29 00:00Z'
UNION ALL
SELECT 'S4_null_signature_rows',                count(*) FROM trades WHERE tx_signature IS NULL
UNION ALL
SELECT 'S4_null_sig_fills_null_or_zero_values',    count(*) FROM fills
  WHERE tx_signature IS NULL AND (price IS NULL OR price = 0 OR size IS NULL OR side IS NULL);

ROLLBACK;
