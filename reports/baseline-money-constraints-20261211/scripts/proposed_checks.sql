-- Proposed CHECK forms, added inside a rolled-back transaction (no migration is written by this job).
-- Re-runs a subset of probe.sql's bad rows and the valid control rows under the new constraints.
\set ON_ERROR_STOP 1
SET client_min_messages = warning;
\o /dev/null
BEGIN;
ALTER TABLE trades
  ADD CONSTRAINT trades_size_ck  CHECK (size IS NULL OR (size > 0 AND size < 170141183460469231731687303715884105728 AND size = trunc(size))),
  ADD CONSTRAINT trades_price_ck CHECK (price IS NULL OR (price > 0 AND price < 'Infinity')),
  ADD CONSTRAINT trades_fee_ck   CHECK (fee IS NULL OR (fee >= 0 AND fee < 'Infinity')),
  ADD CONSTRAINT trades_asset_index_u16_ck CHECK (asset_index BETWEEN 0 AND 65535),
  ADD CONSTRAINT trades_leg_index_ck CHECK (leg_index >= 0),
  ADD CONSTRAINT trades_price_lot_exp_ck CHECK (price_lot_exp IS NULL OR price_lot_exp BETWEEN 0 AND 15),
  ADD CONSTRAINT trades_fill_shape_ck CHECK (is_liquidation OR (side IS NOT NULL AND size IS NOT NULL));
ALTER TABLE lp_vault_events
  ADD CONSTRAINT lp_vault_events_amounts_nan_ck CHECK (collateral_atoms <> 'NaN' AND (lp_amount IS NULL OR lp_amount <> 'NaN'));
ALTER TABLE lp_vault_positions
  ADD CONSTRAINT lp_vault_positions_nonneg_ck CHECK (
    lp_shares >= 0 AND lp_shares <> 'NaN' AND pending_redeem_shares >= 0 AND pending_redeem_shares <> 'NaN'
    AND cost_basis_atoms >= 0 AND cost_basis_atoms <> 'NaN' AND total_deposited_atoms >= 0 AND total_deposited_atoms <> 'NaN'
    AND total_redeemed_atoms >= 0 AND total_redeemed_atoms <> 'NaN' AND realized_pnl_atoms <> 'NaN'
    AND (onchain_lp_shares IS NULL OR (onchain_lp_shares >= 0 AND onchain_lp_shares <> 'NaN')));
ALTER TABLE market_stats
  ADD CONSTRAINT market_stats_money_ck CHECK (
    (volume_24h IS NULL OR (volume_24h >= 0 AND volume_24h < 'Infinity'))
    AND (volume_24h_usd IS NULL OR (volume_24h_usd >= 0 AND volume_24h_usd < 'Infinity'))
    AND (trade_count_24h IS NULL OR trade_count_24h >= 0)
    AND (last_price IS NULL OR (last_price > 0 AND last_price < 'Infinity')));
TRUNCATE probe_result;
SELECT tprobe('C-T00 control valid fill', 'side,size,price,fee,price_lot_exp', '''long'',1,1,0,0', 'size');
SELECT tprobe('C-T00b control size i128 max', 'side,size,price,fee', '''long'',170141183460469231731687303715884105727,1,0', 'size');
SELECT tprobe('C-T00c control liq marker', 'side,size,price,fee,is_liquidation', 'NULL,NULL,NULL,0,true', 'is_liquidation');
SELECT tprobe('C-T01 price negative', 'side,size,price,fee', '''long'',1,-1,0', 'price');
SELECT tprobe('C-T02 price 0', 'side,size,price,fee', '''long'',1,0,0', 'price');
SELECT tprobe('C-T04 price NaN', 'side,size,price,fee', '''long'',1,''NaN'',0', 'price');
SELECT tprobe('C-T05 price Infinity', 'side,size,price,fee', '''long'',1,''Infinity'',0', 'price');
SELECT tprobe('C-T07 size 0', 'side,size,price,fee', '''long'',0,1,0', 'size');
SELECT tprobe('C-T10 size 2^127', 'side,size,price,fee', '''long'',170141183460469231731687303715884105728,1,0', 'size');
SELECT tprobe('C-T12 size 1.5', 'side,size,price,fee', '''long'',1.5,1,0', 'size');
SELECT tprobe('C-T13 size NaN', 'side,size,price,fee', '''long'',''NaN'',1,0', 'size');
SELECT tprobe('C-T16 fee NaN', 'side,size,price,fee', '''long'',1,1,''NaN''', 'fee');
SELECT tprobe('C-T18 side NULL on fill', 'side,size,price,fee', 'NULL,1,1,0', 'size');
SELECT tprobe('C-T20 asset_index 65536', 'side,size,price,fee,asset_index', '''long'',1,1,0,65536', 'asset_index');
SELECT tprobe('C-T26 price_lot_exp 16', 'side,size,price,fee,price_lot_exp', '''long'',1,1,0,16', 'price_lot_exp');
SELECT eprobe('C-E00 control', 'kind,collateral_atoms,lp_amount', '''deposit'',100,100', 'collateral_atoms');
SELECT eprobe('C-E06 collateral NaN', 'kind,collateral_atoms', '''deposit'',''NaN''', 'collateral_atoms');
SELECT pprobe('C-P00 control realized -1', 'lp_shares,realized_pnl_atoms', '1,-1', 'realized_pnl_atoms');
SELECT pprobe('C-P01 lp_shares -1', 'lp_shares', '-1', 'lp_shares');
SELECT pprobe('C-P08 lp_shares NaN', 'lp_shares', '''NaN''', 'lp_shares');
SELECT sprobe('C-S00 control', 'volume_24h,trade_count_24h,last_price', '10,1,1', 'volume_24h');
SELECT sprobe('C-S02 volume NaN', 'volume_24h', '''NaN''', 'volume_24h');
\o
\pset format unaligned
\pset fieldsep '\t'
SELECT tbl, label, verdict, detail FROM probe_result ORDER BY n;
ROLLBACK;
