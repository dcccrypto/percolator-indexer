-- Chain lot_exp per (slab, asset) for backfill_sizing.sql. Fixture values below; for a real DB, \copy from a CSV
-- built from the chain (indexer lot cache / SDK readAssetLotExp). Same psql session as backfill_sizing.sql.
CREATE TEMP TABLE IF NOT EXISTS lot_k(slab_address text, asset_index int, k smallint, PRIMARY KEY (slab_address, asset_index));
INSERT INTO lot_k VALUES ('PLXMixLot6Mkt111111111111111111111111111111', 0, 6), ('PLXMixLot0Ctl111111111111111111111111111111', 0, 0)
ON CONFLICT DO NOTHING;
