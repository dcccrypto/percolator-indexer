-- Each value the writer can send (u16 0..65535) plus out-of-u16 values, inserted one per transaction
-- and rolled back. Prints "range|<value>|<stored or SQLSTATE>".
\set ON_ERROR_STOP on
\pset format unaligned
\pset tuples_only on
DO $$
DECLARE v bigint; got bigint;
BEGIN
  FOREACH v IN ARRAY ARRAY[-32769, -32768, -1, 0, 32767, 32768, 40000, 65535, 65536, 2147483647]::bigint[] LOOP
    BEGIN
      INSERT INTO trades (slab_address, trader, side, size, price, tx_signature, asset_index, leg_index)
      VALUES ('slab' || lpad('7', 40, '0'), 'probe', 'long', 1, 1000000, 'range-' || v, v, 0)
      RETURNING asset_index INTO got;
      RAISE NOTICE 'range|%|stored %', v, got;
      RAISE EXCEPTION 'rollback' USING ERRCODE = 'P0001';
    EXCEPTION
      WHEN SQLSTATE 'P0001' THEN NULL;
      WHEN OTHERS THEN RAISE NOTICE 'range|%|% %', v, SQLSTATE, SQLERRM;
    END;
  END LOOP;
END $$;
