-- READ-ONLY sizing of a trades.price_lot_exp backfill. Run against any copy of the indexer DB after loading the
-- chain lot_exp of every v2.2 (slab, asset) into a temp table (e.g. from the indexer's lot cache / SDK
-- readAssetLotExp; the DB stores no lot_exp). Nothing here writes to trades.
--   \copy lot_k(slab_address, asset_index, k) FROM 'lot_k.csv' CSV
CREATE TEMP TABLE IF NOT EXISTS lot_k(slab_address text, asset_index int, k smallint, PRIMARY KEY (slab_address, asset_index));

-- 1. Size: rows a backfill must touch, by market lot_exp.
--    unit_fix   = NULL ple, priced, k > 0  -> price is per LOT, every notional/raw reader is off by 10^k
--    label_only = NULL ple, priced, k = 0  -> already per token; set ple 0 for hygiene only
--    unknown_k  = NULL ple, priced, no lot_exp known (retired / pre-v2.2 slab) -> cannot be fixed by formula
--    markers    = NULL ple, NULL price (non-fill rows) -> leave NULL (priceLotExpOf contract)
SELECT CASE WHEN tr.price IS NULL THEN 'markers'
            WHEN k.k IS NULL THEN 'unknown_k'
            WHEN k.k = 0 THEN 'label_only'
            ELSE 'unit_fix k=' || k.k END AS bucket,
       count(*) AS rows, count(DISTINCT tr.slab_address) AS slabs,
       min(tr.created_at) AS oldest, max(tr.created_at) AS newest
FROM trades tr
LEFT JOIN lot_k k ON k.slab_address = tr.slab_address AND k.asset_index = COALESCE(tr.asset_index, 0)
WHERE tr.price_lot_exp IS NULL
GROUP BY 1 ORDER BY 1;

-- 2. Guard: every NULL priced row should predate the first ple-written row of its slab (the 20261120 deploy).
--    A non-zero count means NULL rows were written after the switch (old binary still writing, or the
--    column-missing fallback in src/db/insertTradeRow.ts:120-129) and those need per-row review, not the formula.
--    (backfill-price-zero-trades.ts cannot create NULL rows: it only reprices price = 0 rows, which carry ple 0
--    when written after the switch; its risk is repricing ple-0 rows with a mark of unchecked unit.)
SELECT count(*) AS null_after_switch
FROM trades tr
JOIN (SELECT slab_address, min(created_at) AS first_ple FROM trades WHERE price_lot_exp IS NOT NULL GROUP BY 1) s USING (slab_address)
WHERE tr.price_lot_exp IS NULL AND tr.price IS NOT NULL AND tr.created_at > s.first_ple;
-- 2b. Same against a fixed deploy timestamp (psql -v deploy_ts="'<deploy time>'"; fixture: 1 min before the first ple-0 row): also catches a slab that only
--     an old binary wrote to after the deploy (no ple row, so 2a cannot join it).
SELECT count(*) AS null_after_deploy_ts
FROM trades tr WHERE tr.price_lot_exp IS NULL AND tr.price IS NOT NULL AND tr.created_at > :deploy_ts::timestamptz;

-- 3. The per-row formula (shown as a SELECT; the backfill itself is two options, choose one):
--    P (keeps the "indexer writes per token" convention): price := price / 10^k, price_lot_exp := 0
--    L (no price rewrite, smallest change):                price_lot_exp := k
--    Order: L is safe if it ships before the reader fix; P is the simpler end state if it ships together with a
--    k-only reader fix (notional = |size|/1e6 * price * 10^k). P alone breaks the legacy rows for today's readers.
--    L leaves notional readers that ignore ple (launch indexer-db.ts:576/651/667/683/805) exactly as they are
--    for these rows (correct today), P makes those rows wrong for them as well until they apply k. Either way the
--    readers still need k for the ple 0 rows; the backfill alone fixes only per-row price readers that honour ple.
SELECT tr.id, tr.slab_address, tr.price AS price_now, k.k,
       tr.price / power(10::numeric, k.k) AS price_option_p, k.k AS ple_option_l
FROM trades tr JOIN lot_k k ON k.slab_address = tr.slab_address AND k.asset_index = COALESCE(tr.asset_index, 0)
WHERE tr.price_lot_exp IS NULL AND tr.price IS NOT NULL AND k.k > 0
LIMIT 20;
