-- Step 2: backfill in 10k-row batches, one COMMIT per batch (row locks only; writers keep going).
\set ON_ERROR_STOP on
DO $$
DECLARE last uuid := '00000000-0000-0000-0000-000000000000'; nxt uuid; n int; total bigint := 0;
BEGIN
  LOOP
    SELECT id INTO nxt FROM public.trades WHERE id > last ORDER BY id OFFSET 9999 LIMIT 1;
    IF nxt IS NULL THEN SELECT max(id::text)::uuid INTO nxt FROM public.trades WHERE id > last; END IF;
    EXIT WHEN nxt IS NULL;
    UPDATE public.trades SET asset_index_i4 = asset_index WHERE id > last AND id <= nxt AND asset_index_i4 IS DISTINCT FROM asset_index;
    GET DIAGNOSTICS n = ROW_COUNT; total := total + n;
    last := nxt;
    COMMIT;
  END LOOP;
  RAISE NOTICE 'backfilled %', total;
END $$;
