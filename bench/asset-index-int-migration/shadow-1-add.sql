-- Lower-lock rollout, step 1: new INTEGER column + sync trigger. Metadata-only (no rewrite), short lock.
\set ON_ERROR_STOP on
SET lock_timeout = '5s';
BEGIN;
ALTER TABLE public.trades ADD COLUMN asset_index_i4 integer;
CREATE FUNCTION public.trades_asset_index_i4_sync() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.asset_index_i4 := NEW.asset_index; RETURN NEW; END $$;
CREATE TRIGGER trades_asset_index_i4_sync BEFORE INSERT OR UPDATE OF asset_index ON public.trades
  FOR EACH ROW EXECUTE FUNCTION public.trades_asset_index_i4_sync();
COMMIT;
