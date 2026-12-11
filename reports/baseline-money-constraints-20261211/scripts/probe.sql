-- Bad-row probes against the FINAL schema. Each probe runs in its own subtransaction and is
-- rolled back after read-back, so probes never collide on unique keys.
\set ON_ERROR_STOP 1
SET client_min_messages = warning;
\o /dev/null

INSERT INTO markets (slab_address, mint_address, deployer) VALUES ('SLAB_PROBE', 'MINT_PROBE', 'DEPLOYER_PROBE')
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS probe_result (n serial, tbl text, label text, verdict text, detail text);
TRUNCATE probe_result;

CREATE OR REPLACE FUNCTION probe(p_tbl text, p_label text, p_stmt text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE v text; st text; msg text;
BEGIN
  BEGIN
    EXECUTE p_stmt INTO v;
    RAISE EXCEPTION USING ERRCODE = 'ZZ001', MESSAGE = coalesce(v, '<NULL>');
  EXCEPTION
    WHEN SQLSTATE 'ZZ001' THEN
      GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
      INSERT INTO probe_result (tbl, label, verdict, detail) VALUES (p_tbl, p_label, 'STORED', msg);
    WHEN OTHERS THEN
      GET STACKED DIAGNOSTICS st = RETURNED_SQLSTATE, msg = MESSAGE_TEXT;
      INSERT INTO probe_result (tbl, label, verdict, detail) VALUES (p_tbl, p_label, 'REFUSED', st || ' ' || msg);
  END;
END $$;

-- trades: a valid fill is (side long, size 1, price 1, fee 0, asset 0, leg 0, lot 0); each probe changes one field.
CREATE OR REPLACE FUNCTION tprobe(p_label text, p_cols text, p_vals text, p_ret text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  PERFORM probe('trades', p_label, format(
    'INSERT INTO trades (slab_address, trader, tx_signature, %s) VALUES (''SLAB_PROBE'', ''TRADER'', ''SIG_'' || %L, %s) RETURNING (%s)::text',
    p_cols, p_label, p_vals, p_ret));
END $$;

SELECT tprobe('T00 control valid fill',            'side,size,price,fee,price_lot_exp', '''long'',1,1,0,0', 'size||''/''||price');
SELECT tprobe('T01 price negative',                'side,size,price,fee', '''long'',1,-1,0', 'price');
SELECT tprobe('T02 price 0 on a fill',             'side,size,price,fee', '''long'',1,0,0', 'price');
SELECT tprobe('T03 price NULL on a fill',          'side,size,price,fee', '''long'',1,NULL,0', 'coalesce(price::text,''NULL'')');
SELECT tprobe('T04 price ''NaN''',                 'side,size,price,fee', '''long'',1,''NaN'',0', 'price');
SELECT tprobe('T05 price ''Infinity''',            'side,size,price,fee', '''long'',1,''Infinity'',0', 'price');
SELECT tprobe('T06 price 1e7 (above sane 1e6/token)', 'side,size,price,fee', '''long'',1,10000000,0', 'price');
SELECT tprobe('T07 size 0',                        'side,size,price,fee', '''long'',0,1,0', 'size');
SELECT tprobe('T08 size negative',                 'side,size,price,fee', '''long'',-5,1,0', 'size');
SELECT tprobe('T09 size 2^63',                     'side,size,price,fee', '''long'',9223372036854775808,1,0', 'size');
SELECT tprobe('T10 size 2^127 (i128 max+1)',       'side,size,price,fee', '''long'',170141183460469231731687303715884105728,1,0', 'size');
SELECT tprobe('T11 size 2^200',                    'side,size,price,fee', '''long'',power(2::numeric,200),1,0', 'size');
SELECT tprobe('T12 size fractional 1.5',           'side,size,price,fee', '''long'',1.5,1,0', 'size');
SELECT tprobe('T13 size ''NaN''',                  'side,size,price,fee', '''long'',''NaN'',1,0', 'size');
SELECT tprobe('T14 size NULL on a fill',           'side,size,price,fee', '''long'',NULL,1,0', 'coalesce(size::text,''NULL'')');
SELECT tprobe('T15 fee negative',                  'side,size,price,fee', '''long'',1,1,-1', 'fee');
SELECT tprobe('T16 fee ''NaN''',                   'side,size,price,fee', '''long'',1,1,''NaN''', 'fee');
SELECT tprobe('T17 fee NULL',                      'side,size,price,fee', '''long'',1,1,NULL', 'coalesce(fee::text,''NULL'')');
SELECT tprobe('T18 side NULL on a fill',           'side,size,price,fee', 'NULL,1,1,0', 'coalesce(side,''NULL'')');
SELECT tprobe('T19 side ''buy''',                  'side,size,price,fee', '''buy'',1,1,0', 'side');
SELECT tprobe('T20 asset_index 65536 (u16+1)',     'side,size,price,fee,asset_index', '''long'',1,1,0,65536', 'asset_index');
SELECT tprobe('T21 asset_index -1',                'side,size,price,fee,asset_index', '''long'',1,1,0,-1', 'asset_index');
SELECT tprobe('T22 asset_index 2^31',              'side,size,price,fee,asset_index', '''long'',1,1,0,2147483648', 'asset_index');
SELECT tprobe('T23 asset_index NULL',              'side,size,price,fee,asset_index', '''long'',1,1,0,NULL', 'asset_index');
SELECT tprobe('T24 leg_index -1',                  'side,size,price,fee,leg_index', '''long'',1,1,0,-1', 'leg_index');
SELECT tprobe('T25 leg_index 32768',               'side,size,price,fee,leg_index', '''long'',1,1,0,32768', 'leg_index');
SELECT tprobe('T26 price_lot_exp 16 (writer cap 15)', 'side,size,price,fee,price_lot_exp', '''long'',1,1,0,16', 'price_lot_exp');
SELECT tprobe('T27 price_lot_exp -1',              'side,size,price,fee,price_lot_exp', '''long'',1,1,0,-1', 'price_lot_exp');
SELECT tprobe('T28 price_lot_exp 32768',           'side,size,price,fee,price_lot_exp', '''long'',1,1,0,32768', 'price_lot_exp');
SELECT tprobe('T29 price_lot_exp NULL on priced fill', 'side,size,price,fee,price_lot_exp', '''long'',1,1,0,NULL', 'coalesce(price_lot_exp::text,''NULL'')');
SELECT tprobe('T30 price_lot_exp 3 on marker (price NULL)', 'side,size,price,fee,is_liquidation,price_lot_exp', 'NULL,NULL,NULL,0,true,3', 'price_lot_exp');
SELECT tprobe('T31 liq marker carrying size/side/price', 'side,size,price,fee,is_liquidation', '''long'',5,1,0,true', 'size||''/''||side');
SELECT tprobe('T32 size_provenance bogus',         'side,size,price,fee,size_provenance', '''long'',1,1,0,''bogus''', 'size_provenance');
SELECT tprobe('T33 network bogus',                 'side,size,price,fee,network', '''long'',1,1,0,''testnet''', 'network');
SELECT probe('trades', 'T34 tx_signature NULL', $q$INSERT INTO trades (slab_address, trader, side, size, price, fee) VALUES ('SLAB_PROBE','TRADER','long',1,1,0) RETURNING coalesce(tx_signature,'NULL')$q$);

-- market_stats (one row per market; each probe rolls back)
CREATE OR REPLACE FUNCTION sprobe(p_label text, p_cols text, p_vals text, p_ret text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  PERFORM probe('market_stats', p_label, format(
    'INSERT INTO market_stats (slab_address, %s) VALUES (''SLAB_PROBE'', %s) RETURNING (%s)::text', p_cols, p_vals, p_ret));
END $$;
SELECT sprobe('S00 control',                 'volume_24h,trade_count_24h,last_price', '10,1,1', 'volume_24h');
SELECT sprobe('S01 volume_24h negative',     'volume_24h', '-1', 'volume_24h');
SELECT sprobe('S02 volume_24h ''NaN''',      'volume_24h', '''NaN''', 'volume_24h');
SELECT sprobe('S03 volume_24h_usd negative', 'volume_24h_usd', '-1', 'volume_24h_usd');
SELECT sprobe('S04 trade_count_24h negative','trade_count_24h', '-1', 'trade_count_24h');
SELECT sprobe('S05 last_price negative',     'last_price', '-1', 'last_price');
SELECT sprobe('S06 last_price 0',            'last_price', '0', 'last_price');
SELECT sprobe('S07 last_price ''Infinity''', 'last_price', '''Infinity''', 'last_price');
SELECT sprobe('S08 volume_24h 2^200',        'volume_24h', 'power(2::numeric,200)', 'volume_24h');

-- lp_vault_events (valid: deposit, collateral 100, lp_amount 100, domain 0)
CREATE OR REPLACE FUNCTION eprobe(p_label text, p_cols text, p_vals text, p_ret text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  PERFORM probe('lp_vault_events', p_label, format(
    'INSERT INTO lp_vault_events (signature, ix_index, program_id, registry, user_wallet, slot, %s) VALUES (''SIG_'' || %L, 0, ''PROG'', ''REG'', ''USER'', 1, %s) RETURNING (%s)::text',
    p_cols, p_label, p_vals, p_ret));
END $$;
SELECT eprobe('E00 control',                       'kind,collateral_atoms,lp_amount,domain', '''deposit'',100,100,0', 'collateral_atoms');
SELECT eprobe('E01 collateral_atoms negative',     'kind,collateral_atoms', '''deposit'',-1', 'collateral_atoms');
SELECT eprobe('E02 lp_amount negative',            'kind,collateral_atoms,lp_amount', '''deposit'',1,-1', 'lp_amount');
SELECT eprobe('E03 collateral_atoms u128 max',     'kind,collateral_atoms', '''deposit'',340282366920938463463374607431768211455', 'collateral_atoms');
SELECT eprobe('E04 collateral_atoms 10^40',        'kind,collateral_atoms', '''deposit'',power(10::numeric,40)', 'collateral_atoms');
SELECT eprobe('E05 collateral_atoms 1.5 (scale 0)', 'kind,collateral_atoms', '''deposit'',1.5', 'collateral_atoms');
SELECT eprobe('E06 collateral_atoms ''NaN''',      'kind,collateral_atoms', '''deposit'',''NaN''', 'collateral_atoms');
SELECT eprobe('E07 lp_amount ''NaN''',             'kind,collateral_atoms,lp_amount', '''deposit'',1,''NaN''', 'lp_amount');
SELECT eprobe('E08 collateral_atoms ''Infinity''', 'kind,collateral_atoms', '''deposit'',''Infinity''', 'collateral_atoms');
SELECT eprobe('E09 domain 32768 (u16 in smallint)', 'kind,collateral_atoms,domain', '''deposit'',1,32768', 'domain');
SELECT eprobe('E10 domain -1',                     'kind,collateral_atoms,domain', '''deposit'',1,-1', 'domain');
SELECT eprobe('E11 kind bogus',                    'kind,collateral_atoms', '''withdraw'',1', 'kind');
SELECT probe('lp_vault_events', 'E12 slot negative', $q$INSERT INTO lp_vault_events (signature, ix_index, program_id, registry, user_wallet, slot, kind, collateral_atoms) VALUES ('SIG_E12', 0, 'PROG', 'REG', 'USER', -1, 'deposit', 1) RETURNING slot::text$q$);
SELECT probe('lp_vault_events', 'E13 ix_index negative', $q$INSERT INTO lp_vault_events (signature, ix_index, program_id, registry, user_wallet, slot, kind, collateral_atoms) VALUES ('SIG_E13', -1, 'PROG', 'REG', 'USER', 1, 'deposit', 1) RETURNING ix_index::text$q$);
SELECT eprobe('E14 deposit lp_amount NULL',        'kind,collateral_atoms,lp_amount', '''deposit'',1,NULL', 'coalesce(lp_amount::text,''NULL'')');

-- lp_vault_positions
CREATE OR REPLACE FUNCTION pprobe(p_label text, p_cols text, p_vals text, p_ret text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  PERFORM probe('lp_vault_positions', p_label, format(
    'INSERT INTO lp_vault_positions (network, registry, user_wallet, %s) VALUES (''devnet'', ''REG'', ''USER'', %s) RETURNING (%s)::text',
    p_cols, p_vals, p_ret));
END $$;
SELECT pprobe('P00 control',                         'lp_shares,cost_basis_atoms', '1,1', 'lp_shares');
SELECT pprobe('P01 lp_shares negative',              'lp_shares', '-1', 'lp_shares');
SELECT pprobe('P02 pending_redeem_shares negative',  'pending_redeem_shares', '-1', 'pending_redeem_shares');
SELECT pprobe('P03 cost_basis_atoms negative',       'cost_basis_atoms', '-1', 'cost_basis_atoms');
SELECT pprobe('P04 total_deposited_atoms negative',  'total_deposited_atoms', '-1', 'total_deposited_atoms');
SELECT pprobe('P05 total_redeemed_atoms negative',   'total_redeemed_atoms', '-1', 'total_redeemed_atoms');
SELECT pprobe('P06 onchain_lp_shares negative',      'onchain_lp_shares', '-1', 'onchain_lp_shares');
SELECT pprobe('P07 realized_pnl_atoms negative (legit loss)', 'realized_pnl_atoms', '-1', 'realized_pnl_atoms');
SELECT pprobe('P08 lp_shares ''NaN''',               'lp_shares', '''NaN''', 'lp_shares');
SELECT pprobe('P09 lp_shares 1.5 (scale 0)',         'lp_shares', '1.5', 'lp_shares');
SELECT pprobe('P10 event_count negative',            'event_count', '-1', 'event_count');
SELECT probe('lp_vault_positions', 'P11 network bogus', $q$INSERT INTO lp_vault_positions (network, registry, user_wallet) VALUES ('testnet', 'REG', 'USER') RETURNING network$q$);
SELECT pprobe('P12 lp_shares 10^40',                 'lp_shares', 'power(10::numeric,40)', 'lp_shares');

-- v22_events.amount (money column on the event table; context only)
SELECT probe('v22_events', 'V01 amount negative', $q$INSERT INTO v22_events (signature, ix_index, kind, network, amount) VALUES ('S',0,'bond_deposit','devnet',-1) RETURNING amount::text$q$);
SELECT probe('v22_events', 'V02 amount ''NaN''',  $q$INSERT INTO v22_events (signature, ix_index, kind, network, amount) VALUES ('S',0,'bond_deposit','devnet','NaN') RETURNING amount::text$q$);
SELECT probe('v22_events', 'V03 network bogus',  $q$INSERT INTO v22_events (signature, ix_index, kind, network, amount) VALUES ('S',0,'bond_deposit','testnet',1) RETURNING network$q$);

\o
\pset format unaligned
\pset fieldsep '\t'
SELECT tbl, label, verdict, detail FROM probe_result ORDER BY n;
