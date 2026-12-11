-- Step 3: build the two asset_index indexes on the new column without blocking writes,
-- then prove NOT NULL with a NOT VALID check + VALIDATE (SHARE UPDATE EXCLUSIVE, writers keep going).
\set ON_ERROR_STOP on
SET maintenance_work_mem = '256MB';
CREATE UNIQUE INDEX CONCURRENTLY uq_trades_sig_asset_leg_i4 ON public.trades USING btree (tx_signature, asset_index_i4, leg_index) NULLS NOT DISTINCT;
CREATE INDEX CONCURRENTLY idx_trades_position_lookup_cover_i4 ON public.trades USING btree (trader, slab_address, asset_index_i4, network, id)
  INCLUDE (side, size, is_liquidation, created_at, tx_signature);
SET lock_timeout = '5s';
ALTER TABLE public.trades ADD CONSTRAINT trades_asset_index_i4_nn CHECK (asset_index_i4 IS NOT NULL) NOT VALID;
RESET lock_timeout;
ALTER TABLE public.trades VALIDATE CONSTRAINT trades_asset_index_i4_nn;
