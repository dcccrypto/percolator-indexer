-- cleanup_old_trades (v17 baseline) deleted trades rows older than days_to_keep by created_at.
-- trades is not a cache: it is the only record of a wallet's fills, and
-- src/db/traderNetPosition.ts sums the whole (trader, slab, asset) history to turn a
-- RebalanceReduce (tag 44) into a written fill. After cleanup_old_trades(365) an old opening
-- fill is gone and the next close is written with the wrong side and size (net long 75 ->
-- "long 25" instead of "short 50"); a deleted liquidation marker also silences the guard that
-- skips such closes. days_to_keep <= 0 deleted every row. Nothing in this repo calls it.
-- The function now refuses, so any scheduled caller fails loudly instead of deleting history.
BEGIN;

CREATE OR REPLACE FUNCTION public.cleanup_old_trades(days_to_keep INTEGER DEFAULT 365) RETURNS void
LANGUAGE plpgsql
SET search_path = public
AS $$
BEGIN
  RAISE EXCEPTION 'cleanup_old_trades is disabled: trades is the full fill history that net positions are computed from (days_to_keep=%)', days_to_keep
    USING ERRCODE = 'P0001';
END;
$$;

REVOKE ALL ON FUNCTION public.cleanup_old_trades(integer) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.cleanup_old_trades(integer) TO service_role;

COMMIT;
