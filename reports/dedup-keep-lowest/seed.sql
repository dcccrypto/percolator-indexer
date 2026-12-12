-- seed.sql — replay the write sequences of the in-window writers (5ee8735, last writer
-- state before 20260903120000) into a scratch DB built from migrations < 20260903.
-- Run against the scratch cluster only (pg.sh, /tmp/dkl/pg :55621). Never a hosted DB.
--
-- Every write goes through wr(), which issues exactly what the writer issued:
--   webhook / stream : insertTradeRows -> PostgREST upsert ignoreDuplicates
--                      = INSERT .. ON CONFLICT (tx_signature, asset_index, leg_index) DO NOTHING
--   poll             : insertTradeRow  -> plain INSERT, 23505 swallowed (same effect)
--   poll single-fill : tradeExistsBySignature(sig, network) first; any row -> skip the fill
--   hypothetical     : a NULL-signature writer (none exists in src in the window, see REPORT.md)
-- and records (class, writer, write order, outcome) in w so survivors can be attributed.
\set ON_ERROR_STOP on

CREATE TABLE w (
  seq     bigserial PRIMARY KEY,           -- global write order
  cls     text NOT NULL,
  writer  text NOT NULL,
  id      uuid,                            -- NULL = not stored
  outcome text NOT NULL                    -- stored | conflict_dropped | exists_skip
);
-- the one correct fill per (class, slab, asset): what chain truth says the row must hold
CREATE TABLE truth (cls text, slab text, asset int, side text, size numeric, price numeric);

INSERT INTO markets (slab_address, mint_address, deployer)
SELECT 'SLAB' || g, 'MINT' || g, 'DEP' FROM generate_series(1, 2) g;

CREATE FUNCTION wr(p_cls text, p_writer text, p_slab text, p_side text, p_size numeric,
                   p_price numeric, p_sig text, p_asset int, p_leg int, p_liq boolean,
                   p_exists_check boolean DEFAULT false)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE v_id uuid;
BEGIN
  IF p_exists_check AND EXISTS (SELECT 1 FROM trades WHERE tx_signature = p_sig AND network = 'devnet') THEN
    INSERT INTO w (cls, writer, outcome) VALUES (p_cls, p_writer, 'exists_skip');
    RETURN;
  END IF;
  INSERT INTO trades (slab_address, trader, side, size, price, fee, tx_signature,
                      asset_index, leg_index, is_liquidation, network, created_at)
  VALUES (p_slab, 'TRADER', p_side, p_size, p_price, 0, p_sig, p_asset, p_leg, p_liq,
          'devnet', clock_timestamp())
  ON CONFLICT (tx_signature, asset_index, leg_index) DO NOTHING
  RETURNING id INTO v_id;
  INSERT INTO w (cls, writer, id, outcome)
  VALUES (p_cls, p_writer, v_id, CASE WHEN v_id IS NULL THEN 'conflict_dropped' ELSE 'stored' END);
END $$;

-- Prices for one fill (all v17, price column in dollars in the window):
--   webhook : post-tx accountData mark_ewma_e6 / 1e6          = 85.187279  (correct)
--   poll    : current mark at poll time (<= 5 min later) / 1e6 = 85.301000  (stale) or 0 on read failure
--   stream  : readMarkPriceE6 raw e6, NOT divided until #204 (2026-09-28) = 85187279 (x1e6)
-- Truth: long 1000000 @ 85.187279.

-- ── A. Same-key NULL-signature pairs: the ONLY rows step 1 can delete ────────
-- 500 pairs per sub-class, each pair on its own asset_index so pairs stay isolated
-- (shared insertTrade-style rows would all sit on asset 0 / leg 0: see A5).
-- A1..A4: the WORSE row is written first; A1g..A4g controls: the correct row first.
DO $$
DECLARE i int; c text; bad record;
BEGIN
  FOR i IN 1..500 LOOP
    FOREACH c IN ARRAY ARRAY['A1_price0','A2_nullsize','A3_unitprice','A4_wrongside'] LOOP
      SELECT * INTO bad FROM (VALUES
        ('A1_price0',    'long',  1000000::numeric, 0::numeric),
        ('A2_nullsize',  'long',  NULL,             85.187279),
        ('A3_unitprice', 'long',  1000000,          85187279),
        ('A4_wrongside', 'short', 1000000,          85.187279)) v(k, side, size, price)
      WHERE k = c;
      -- worse first
      PERFORM wr(c, 'hyp_bad',  'SLAB1', bad.side, bad.size, bad.price, NULL,
                 (CASE c WHEN 'A1_price0' THEN 0 WHEN 'A2_nullsize' THEN 1000 WHEN 'A3_unitprice' THEN 2000 ELSE 3000 END) + i, 0, false);
      PERFORM wr(c, 'hyp_good', 'SLAB1', 'long', 1000000, 85.187279, NULL,
                 (CASE c WHEN 'A1_price0' THEN 0 WHEN 'A2_nullsize' THEN 1000 WHEN 'A3_unitprice' THEN 2000 ELSE 3000 END) + i, 0, false);
      -- control: correct first
      PERFORM wr(c || '_goodfirst', 'hyp_good', 'SLAB1', 'long', 1000000, 85.187279, NULL,
                 (CASE c WHEN 'A1_price0' THEN 10000 WHEN 'A2_nullsize' THEN 11000 WHEN 'A3_unitprice' THEN 12000 ELSE 13000 END) + i, 0, false);
      PERFORM wr(c || '_goodfirst', 'hyp_bad',  'SLAB1', bad.side, bad.size, bad.price, NULL,
                 (CASE c WHEN 'A1_price0' THEN 10000 WHEN 'A2_nullsize' THEN 11000 WHEN 'A3_unitprice' THEN 12000 ELSE 13000 END) + i, 0, false);
    END LOOP;
  END LOOP;
END $$;
-- A5: two DIFFERENT genuine NULL-signature fills (different slabs, different txs) on the
-- default key (asset 0, leg 0). Not duplicates at all.
SELECT wr('A5_distinct_nullsig', 'hyp_s1', 'SLAB1', 'long',  1000000, 85.187279, NULL, 0, 0, false);
SELECT wr('A5_distinct_nullsig', 'hyp_s2', 'SLAB2', 'short', 2500000, 12.5,      NULL, 0, 0, false);
INSERT INTO truth VALUES ('A5_distinct_nullsig','SLAB1',0,'long',1000000,85.187279),
                         ('A5_distinct_nullsig','SLAB2',0,'short',2500000,12.5);

-- ── B. Bug 1 (#195/#197): webhook renumbered markers + fills by position ─────
-- Tx = [liquidation crank marker (asset 3), TradeCpi fill (asset 3)] on SLAB1.
--   webhook (pre-#197): marker leg 0, fill leg 1
--   poll   : marker leg 1000 (written BEFORE the exists check), fill leg 0
--            (batch path: per-leg insert; single path: tradeExistsBySignature skip)
--   stream : fill leg 0, marker leg 1000 (one batch upsert)
-- B1 poll(batch) first, B2 poll(single) first, B3 webhook first then poll(batch),
-- B4 webhook first then poll(single), B5 stream first then webhook, B6 webhook then stream,
-- B7 = B1 with the poll's slab read failing (price 0).
CREATE FUNCTION tx_b(p_cls text, p_order text, p_poll_price numeric) RETURNS void LANGUAGE plpgsql AS $$
DECLARE s text := 'SIG_' || p_cls; w0 text;
BEGIN
  FOREACH w0 IN ARRAY string_to_array(p_order, ',') LOOP
    IF w0 = 'webhook' THEN
      PERFORM wr(p_cls, 'webhook', 'SLAB1', NULL, NULL, NULL, s, 3, 0, true);
      PERFORM wr(p_cls, 'webhook', 'SLAB1', 'long', 1000000, 85.187279, s, 3, 1, false);
    ELSIF w0 = 'poll_batch' THEN
      PERFORM wr(p_cls, 'poll', 'SLAB1', NULL, NULL, NULL, s, 3, 1000, true);
      PERFORM wr(p_cls, 'poll', 'SLAB1', 'long', 1000000, p_poll_price, s, 3, 0, false);
    ELSIF w0 = 'poll_single' THEN
      PERFORM wr(p_cls, 'poll', 'SLAB1', NULL, NULL, NULL, s, 3, 1000, true);
      PERFORM wr(p_cls, 'poll', 'SLAB1', 'long', 1000000, p_poll_price, s, 3, 0, false, true);
    ELSIF w0 = 'stream' THEN
      PERFORM wr(p_cls, 'stream', 'SLAB1', 'long', 1000000, 85187279, s, 3, 0, false);
      PERFORM wr(p_cls, 'stream', 'SLAB1', NULL, NULL, NULL, s, 3, 1000, true);
    END IF;
  END LOOP;
  INSERT INTO truth VALUES (p_cls, 'SLAB1', 3, 'long', 1000000, 85.187279);
END $$;
SELECT tx_b('B1_poll_batch_first',   'poll_batch,webhook',  85.301);
SELECT tx_b('B2_poll_single_first',  'poll_single,webhook', 85.301);
SELECT tx_b('B3_webhook_first_batch','webhook,poll_batch',  85.301);
SELECT tx_b('B4_webhook_first_single','webhook,poll_single',85.301);
SELECT tx_b('B5_stream_first',       'stream,webhook',      85.301);
SELECT tx_b('B6_webhook_first_stream','webhook,stream',     85.301);
SELECT tx_b('B7_poll_price0_first',  'poll_batch,webhook',  0);

-- ── C. Plain single-fill tx, no marker: every path keys it (sig, asset, 0) ────
-- The second writer is dropped at WRITE time by ON CONFLICT; step 1 sees one row.
CREATE FUNCTION tx_c(p_cls text, p_order text, p_poll_price numeric) RETURNS void LANGUAGE plpgsql AS $$
DECLARE s text := 'SIG_' || p_cls; w0 text;
BEGIN
  FOREACH w0 IN ARRAY string_to_array(p_order, ',') LOOP
    IF w0 = 'webhook' THEN PERFORM wr(p_cls, 'webhook', 'SLAB1', 'long', 1000000, 85.187279, s, 5, 0, false);
    ELSIF w0 = 'poll' THEN PERFORM wr(p_cls, 'poll', 'SLAB1', 'long', 1000000, p_poll_price, s, 5, 0, false, true);
    ELSIF w0 = 'stream' THEN PERFORM wr(p_cls, 'stream', 'SLAB1', 'long', 1000000, 85187279, s, 5, 0, false);
    END IF;
  END LOOP;
  INSERT INTO truth VALUES (p_cls, 'SLAB1', 5, 'long', 1000000, 85.187279);
END $$;
SELECT tx_c('C1_stream_first',  'stream,webhook,poll', 85.301);
SELECT tx_c('C2_poll0_first',   'poll,webhook',        0);
SELECT tx_c('C3_webhook_first', 'webhook,poll,stream', 85.301);

-- ── D. Key has no slab: tx with a fill on SLAB1 and a fill on SLAB2, both asset 0 ──
--   webhook / stream: tx-global position -> (SLAB1,0,0), (SLAB2,0,1)
--   poll of SLAB2   : leg = position inside its own ix -> (SLAB2,0,0)
CREATE FUNCTION tx_d(p_cls text, p_order text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE s text := 'SIG_' || p_cls; w0 text;
BEGIN
  FOREACH w0 IN ARRAY string_to_array(p_order, ',') LOOP
    IF w0 = 'webhook' THEN
      PERFORM wr(p_cls, 'webhook', 'SLAB1', 'long',  1000000, 85.187279, s, 0, 0, false);
      PERFORM wr(p_cls, 'webhook', 'SLAB2', 'short', 2500000, 12.5,      s, 0, 1, false);
    ELSIF w0 = 'poll_s2' THEN
      PERFORM wr(p_cls, 'poll', 'SLAB2', 'short', 2500000, 12.61, s, 0, 0, false, true);
    END IF;
  END LOOP;
  INSERT INTO truth VALUES (p_cls,'SLAB1',0,'long',1000000,85.187279), (p_cls,'SLAB2',0,'short',2500000,12.5);
END $$;
SELECT tx_d('D1_poll_slab2_first', 'poll_s2,webhook');
SELECT tx_d('D2_webhook_first',    'webhook,poll_s2');

-- Pre-migration invariant: two rows with the same NON-NULL key cannot exist.
DO $$ BEGIN
  INSERT INTO trades (slab_address, trader, side, size, price, tx_signature, asset_index, leg_index)
  VALUES ('SLAB1','X','long',1,1,'SIG_C3_webhook_first',5,0);
  RAISE EXCEPTION 'invariant broken: same-key non-NULL duplicate accepted';
EXCEPTION WHEN unique_violation THEN RAISE NOTICE 'invariant ok: same non-NULL key -> 23505';
END $$;
