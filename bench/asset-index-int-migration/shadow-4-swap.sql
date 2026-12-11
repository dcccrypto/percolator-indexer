-- Step 4: the swap. The only ACCESS EXCLUSIVE step; no rewrite, no index build, no full scan
-- (SET NOT NULL is proved by the validated CHECK, PG >= 12).
\set ON_ERROR_STOP on
SET lock_timeout = '5s';
BEGIN;
DROP TRIGGER trades_asset_index_i4_sync ON public.trades;
DROP FUNCTION public.trades_asset_index_i4_sync();
ALTER TABLE public.trades DROP COLUMN asset_index;   -- also drops uq_trades_sig_asset_leg + idx_trades_position_lookup_cover
ALTER TABLE public.trades RENAME COLUMN asset_index_i4 TO asset_index;
ALTER TABLE public.trades ALTER COLUMN asset_index SET DEFAULT 0;
ALTER TABLE public.trades ALTER COLUMN asset_index SET NOT NULL;
ALTER TABLE public.trades DROP CONSTRAINT trades_asset_index_i4_nn;
ALTER INDEX public.uq_trades_sig_asset_leg_i4 RENAME TO uq_trades_sig_asset_leg;
ALTER INDEX public.idx_trades_position_lookup_cover_i4 RENAME TO idx_trades_position_lookup_cover;
COMMIT;
NOTIFY pgrst, 'reload schema';
ANALYZE public.trades (asset_index);
