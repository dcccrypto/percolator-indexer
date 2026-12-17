/**
 * Lean decoder: turns ONE confirmed Percolator-Lean transaction into indexer rows.
 *
 * WHY THIS EXISTS. The Lean Core emits no events (percolator-lean ARCHITECTURE.md §2 "Core events"): a fill, a liquidation or a
 * deposit is visible only in (a) the instruction data, (b) the transaction's token-balance changes and (c) the account state
 * the transaction left behind. So every row below is derived from those three and from nothing else, and each field says which.
 *
 * THE EVIDENCE RULES (a row is written only when its evidence is complete; otherwise the instruction goes to `unresolved`):
 *  - FILLS (core op 23 TradeWithMatcher). The instruction carries only `maxQty` / `limitPrice` (requests). What was executed is
 *    in the matcher ctx the Core read after the CPI (TradeAndLiqOps.lean `settleMatcherOffersLoop`: `mcData + 16 + i*16` =
 *    (execPrice, fillQty), validated `0 < fill <= maxQty`, limit price enforced, header `seq` == the request's seq). The decoder
 *    reads those slots from the ctx's POST state and accepts them only when the ctx `seq` equals the `seq` in the matcher
 *    request that this same transaction's CPI carried (request @24): a ctx that a LATER instruction or transaction rewrote has
 *    another seq and is refused, never read as this fill.
 *  - FEES. Every trade fee is credited 100% to `Market.rewardAccrued` (Kernels.lean `creditTradeFee` :854-859), so the fee of a
 *    fill is the market's `rewardAccrued` POST - PRE, accepted only when exactly one fee-affecting instruction of the transaction
 *    names that market and both states are present.
 *  - LIQUIDATIONS (op 12). Size = the victim leg's rawBasis PRE - POST (the Core closes `rawClose`, which is bounded by `reqQty`
 *    and forced to the whole leg on bankruptcy), price = the market mark, fee = the liquidator token account's balance change.
 *  - DEPOSITS / WITHDRAWALS. Amount = instruction data, cross-checked against the vault token account's balance change when the
 *    transaction meta carries it (a mismatch is `unresolved`, never silently written).
 *  - MARKETS (op 2). Parameters = instruction data; marketId = the market account's POST state.
 *
 * Units written (same as the v2.2 rows the rest of the indexer produces): `trades.size` = base quantity in POS_SCALE (1e6)
 * units, `trades.price` = USD per token (E6 / 1e6, `price_lot_exp` 0), `trades.fee` = USD (6-decimal collateral atoms / 1e6).
 * `trades.side` is the direction of the ROW'S TRADER'S trade: 'long' = buys, 'short' = sells (for a liquidation row: the side
 * of the liquidated position).
 */
import {
  CORE_OP,
  OfferOff,
  ReqOff,
  SIDE,
  TRADE_MODE,
  VAULT_OP,
  MAGIC,
  keyAt,
  readCtxQuotes,
  readMarket,
  readPortfolio,
  readPvReceipt,
  u32,
  u64,
} from "./layout.js";
import { decodeCompanionLog64, type CompanionModule } from "./events.js";

const COMPANION_KIND = {
  reward: "reward_module_event",
  insurance: "ins_module_event",
  riskController: "risk_controller_event",
  longTailVault: "long_tail_vault_event",
} as const;
import type { IndexerTradeRow } from "../db/insertTradeRow.js";
import type { LpVaultEvent } from "../lpVault/decoder.js";
import type { AccountSnap, LeanDecoded, LeanEventKind, LeanEventRow, LeanIx, LeanPrograms, LeanTx, StateReader } from "./types.js";

const E6 = 1_000_000;
/** trades.leg_index of a liquidation row: the v2.2 marker convention (services/v22LogEvents.ts `liquidationMarkers`). */
const LIQ_LEG_BASE = 1000;
/** lean_events.inner_index of a `fill` event: one instruction (a k-leg TradeWithMatcher) holds k fills, so the fill ordinal is the key
 *  (same idea as v22FillEvents.LOG_EVENT_INNER_BASE: it cannot collide with a real inner-instruction position). */
export const FILL_INNER_BASE = 1_000_000;

const CORE_NAMES: Readonly<Record<number, string>> = Object.fromEntries(Object.entries(CORE_OP).map(([k, v]) => [v, k]));
const VAULT_NAMES: Readonly<Record<number, string>> = Object.fromEntries(Object.entries(VAULT_OP).map(([k, v]) => [v, k]));

/** Core ops that cannot move a Market's `rewardAccrued`: a market named only by these has no fee question. */
const FEE_NEUTRAL_OPS: ReadonlySet<number> = new Set([
  CORE_OP.RefreshLeg,
  CORE_OP.UpdateOracle,
  CORE_OP.InitPortfolio,
  CORE_OP.DepositCollateral,
  CORE_OP.WithdrawCollateral,
  CORE_OP.SetPortfolioMatcher,
]);

interface Loc {
  ixIndex: number;
  /** -1 = top level */
  innerIndex: number;
  ix: LeanIx;
  /** instructions executed after this one in the same inner group (where its CPIs are); a top-level ix's own CPIs for a top-level ix */
  after: readonly LeanIx[];
}

const iso = (t: number | null): string | null => (t == null ? null : new Date(t * 1000).toISOString());
const usd = (atoms: bigint): number => Number(atoms) / E6;
const asNumber = (v: bigint): number | null => (v <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(v) : null);

export function decodeLeanTransaction(tx: LeanTx, programs: LeanPrograms, states: StateReader): LeanDecoded {
  const out: LeanDecoded = { signature: tx.signature, trades: [], markets: [], events: [], lpVaultEvents: [], unresolved: [], ignored: [] };
  if (tx.failed) return out;
  const blockTime = iso(tx.blockTime);

  // ---- flatten (top-level, then its CPIs) ----
  const locs: Loc[] = [];
  tx.instructions.forEach((top, i) => {
    locs.push({ ixIndex: i, innerIndex: -1, ix: top, after: top.inner });
    top.inner.forEach((ix, j) => locs.push({ ixIndex: i, innerIndex: j, ix, after: top.inner.slice(j + 1) }));
  });
  const isCore = (l: Loc) => programs.core.has(l.ix.programId) && l.ix.data.length >= 1;

  // How many fee-affecting core instructions name each market (fee attribution is exact only for exactly one).
  const marketTouches = new Map<string, number>();
  for (const l of locs) {
    if (!isCore(l) || FEE_NEUTRAL_OPS.has(l.ix.data[0])) continue;
    for (const k of new Set(l.ix.accounts)) marketTouches.set(k, (marketTouches.get(k) ?? 0) + 1);
  }

  // ---- helpers ----
  const unresolved = (l: Loc, op: string, reason: string, rowWritten = false) =>
    out.unresolved.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, op, reason, rowWritten });
  const event = (l: Loc, kind: LeanEventKind, e: Partial<Pick<LeanEventRow, "slab_address" | "actor" | "subject" | "amount" | "detail">>, innerIndex = l.innerIndex) =>
    out.events.push({
      signature: tx.signature,
      ix_index: l.ixIndex,
      inner_index: innerIndex,
      kind,
      slab_address: e.slab_address ?? null,
      actor: e.actor ?? null,
      subject: e.subject ?? null,
      amount: e.amount ?? null,
      // an instruction reached by CPI (e.g. the vault's own core DepositCollateral) is flagged so a "user deposits" sum can exclude it
      detail: l.innerIndex >= 0 ? { ...(e.detail ?? {}), via_cpi: true, parent_program: tx.instructions[l.ixIndex]?.programId ?? null } : e.detail ?? {},
      slot: tx.slot,
      block_time: blockTime,
    });
  const snap = (key: string | undefined): AccountSnap => (key ? states(key) ?? {} : {});
  /** The instruction is long/wide enough to be decoded (else `unresolved`: a truncated or foreign layout is never guessed at). */
  const shape = (l: Loc, name: string, minData: number, minAccounts: number): boolean => {
    if (l.ix.data.length >= minData && l.ix.accounts.length >= minAccounts) return true;
    unresolved(l, name, `unexpected shape: ${l.ix.data.length} data bytes / ${l.ix.accounts.length} accounts (need >= ${minData} / ${minAccounts})`);
    return false;
  };
  /** Market fee credited by this transaction (rewardAccrued POST - PRE), only when attributable to a single instruction. */
  const feeOf = (market: string): { atoms: bigint | null; why: string | null } => {
    const m = snap(market);
    const pre = readMarket(m.pre);
    const post = readMarket(m.post);
    if (!pre || !post) return { atoms: null, why: "market state before/after not available" };
    const n = marketTouches.get(market) ?? 0;
    if (n !== 1) return { atoms: null, why: `${n} fee-affecting instructions name this market` };
    if (post.rewardAccrued < pre.rewardAccrued) return { atoms: null, why: "rewardAccrued decreased" };
    return { atoms: post.rewardAccrued - pre.rewardAccrued, why: null };
  };
  /** Token-balance change of `account` (post - pre) from the transaction meta, or null when the meta does not list it. */
  const tokenChange = (account: string | undefined): bigint | null => {
    const t = account ? tx.tokenDeltas.get(account) : undefined;
    return t ? t.post - t.pre : null;
  };
  let fillOrdinal = 0;
  let liqOrdinal = 0;

  // =====================================================================================================================
  // op 23 TradeWithMatcher: accounts [dex, takerPfl, taker(S), lpPfl, matcherProg, matcherCtx, market_0..k-1, ...]; data
  // [23, k, (mode, takerIsLong, maxQty u64, limitPrice u64) x k] (TradeAndLiqOps.lean handleTradeWithMatcher :648-660, percolator-cli
  // instructions.ts tradeWithMatcher :409-441).
  // =====================================================================================================================
  function decodeTradeWithMatcher(l: Loc): void {
    const d = l.ix.data;
    const a = l.ix.accounts;
    const name = "TradeWithMatcher";
    if (!shape(l, name, 2, 7)) return;
    const k = d[1];
    if (k < 1 || k > 8 || d.length < 2 + 18 * k || a.length < 6 + k) return void unresolved(l, name, `bad leg count ${k} for ${d.length} data bytes / ${a.length} accounts`);
    const [dex, takerPfl, taker, lpPfl, matcherProg, matcherCtx] = a;
    // The CPI request the Core sent to the matcher (same top-level instruction, after this one): [2, k, .., seq@24, offers@32].
    const req = l.after.find(
      (x) => x.programId === matcherProg && x.data.length >= ReqOff.offersBase + 48 * k && x.data[ReqOff.tag] === 2 && x.data[ReqOff.k] === k,
    );
    if (!req) return void unresolved(l, name, "matcher CPI request not found in the transaction's inner instructions");
    const reqSeq = u64(req.data, ReqOff.seq);
    const ctx = snap(matcherCtx);
    const quotes = readCtxQuotes(ctx.post, k);
    if (!quotes) return void unresolved(l, name, "matcher ctx POST state missing or not a valid MRET ctx");
    if (quotes.seq !== reqSeq) {
      return void unresolved(l, name, `matcher ctx seq ${quotes.seq} != this CPI's request seq ${reqSeq} (ctx was rewritten after this instruction; quote not attributable)`);
    }
    const preQuotes = readCtxQuotes(ctx.pre, 0);
    if (preQuotes && preQuotes.seq + 1n !== reqSeq) {
      return void unresolved(l, name, `matcher ctx PRE seq ${preQuotes.seq} + 1 != request seq ${reqSeq}`);
    }
    const takerPre = readPortfolio(snap(takerPfl).pre);
    for (let i = 0; i < k; i++) {
      const o = 2 + 18 * i;
      const mode = d[o];
      const takerIsLong = d[o + 1] !== 0;
      const maxQty = u64(d, o + 2);
      const limitPrice = u64(d, o + 10);
      const market = a[6 + i];
      const q = quotes.quotes[i];
      // Core (validateMatcherLeg): 0 < execPrice <= MAX_PRICE, 0 < fillQty <= maxQty, else the whole transaction fails.
      if (q.execPrice <= 0n || q.fillQty <= 0n || q.fillQty > maxQty) {
        unresolved(l, name, `leg ${i}: ctx quote (${q.execPrice}, ${q.fillQty}) violates the Core's own validation (maxQty ${maxQty})`);
        continue;
      }
      // takerIsBuying (TradeAndLiqOps.lean settleMatcherOffersLoop): (mode != CLOSE && takerIsLong) || (mode == CLOSE && !takerIsLong)
      const takerIsBuying = (mode !== TRADE_MODE.CLOSE && takerIsLong) || (mode === TRADE_MODE.CLOSE && !takerIsLong);
      const fee = feeOf(market);
      const mark = u64(req.data, ReqOff.offersBase + 48 * i + OfferOff.markPrice);
      const price = Number(q.execPrice) / E6;
      const row: IndexerTradeRow = {
        slab_address: market,
        trader: taker,
        side: takerIsBuying ? "long" : "short",
        size: q.fillQty.toString(),
        price,
        fee: fee.atoms === null ? 0 : usd(fee.atoms),
        tx_signature: tx.signature,
        asset_index: 0,
        leg_index: fillOrdinal,
        is_liquidation: false,
        // (execPrice, fillQty) are what the matcher returned AND the Core validated and settled: exact, not a request bound.
        size_provenance: "matcher_exact",
        created_at: blockTime ?? undefined,
      };
      out.trades.push(row);
      if (fee.atoms === null) unresolved(l, name, `leg ${i}: fee not attributed (${fee.why}); trades.fee written as 0`, true);
      event(l, "fill", {
        slab_address: market,
        actor: taker,
        subject: takerPfl,
        amount: q.fillQty.toString(),
        detail: {
          leg: i,
          fill_ordinal: fillOrdinal,
          op: "TradeWithMatcher",
          mode,
          taker_is_long_flag: takerIsLong,
          taker_is_buying: takerIsBuying,
          exec_price_e6: q.execPrice.toString(),
          fill_qty: q.fillQty.toString(),
          requested_qty: maxQty.toString(),
          limit_price_e6: limitPrice.toString(),
          mark_price_e6: mark.toString(),
          fee_atoms: fee.atoms === null ? null : fee.atoms.toString(),
          matcher_seq: reqSeq.toString(),
          dex,
          taker_portfolio: takerPfl,
          lp_portfolio: lpPfl,
          matcher_program: matcherProg,
          matcher_ctx: matcherCtx,
          taker_legs_before: takerPre ? takerPre.legs.map((x) => ({ market: x.market, side: x.side, raw: x.rawBasis.toString() })) : null,
        },
      }, FILL_INNER_BASE + fillOrdinal);
      fillOrdinal++;
    }
  }

  // =====================================================================================================================
  // op 11 Trade (bilateral, both owners sign): accounts [dex, market, longPfl, longOwner(S), shortPfl, shortOwner(S)]; data
  // [11, mode, qty u64 @2, execPrice u64 @10] (execPrice 0 = at mark). Only modes OPEN (0) and CLOSE (1) are decoded.
  // =====================================================================================================================
  function decodeBilateralTrade(l: Loc): void {
    const d = l.ix.data;
    const a = l.ix.accounts;
    const name = "Trade";
    if (!shape(l, name, 10, 6)) return;
    const mode = d[1];
    if (mode !== TRADE_MODE.OPEN && mode !== TRADE_MODE.CLOSE) return void unresolved(l, name, `bilateral mode ${mode} is not decoded (only 0 open / 1 close)`);
    const qty = u64(d, 2);
    const execPrice = d.length >= 18 ? u64(d, 10) : 0n;
    const [dex, market, longPfl, longOwner, shortPfl, shortOwner] = a;
    let priceE6 = execPrice;
    if (priceE6 === 0n) {
      const m = snap(market);
      const mk = readMarket(m.pre) ?? readMarket(m.post);
      if (!mk) return void unresolved(l, name, "execPrice 0 (= at mark) and no market state to read the mark from");
      priceE6 = mk.markPrice;
    }
    if (qty <= 0n || priceE6 <= 0n) return void unresolved(l, name, `qty ${qty} / price ${priceE6} not positive`);
    const fee = feeOf(market);
    // The long party BUYS on an open and SELLS on a close; the row is the long party's (one row per fill: volume is not doubled).
    out.trades.push({
      slab_address: market,
      trader: longOwner,
      side: mode === TRADE_MODE.OPEN ? "long" : "short",
      size: qty.toString(),
      price: Number(priceE6) / E6,
      fee: fee.atoms === null ? 0 : usd(fee.atoms),
      tx_signature: tx.signature,
      asset_index: 0,
      leg_index: fillOrdinal,
      is_liquidation: false,
      size_provenance: "legacy_unverified",
      created_at: blockTime ?? undefined,
    });
    if (fee.atoms === null) unresolved(l, name, `fee not attributed (${fee.why}); trades.fee written as 0`, true);
    event(l, "fill", {
      slab_address: market,
      actor: longOwner,
      subject: longPfl,
      amount: qty.toString(),
      detail: {
        op: "Trade",
        mode,
        fill_ordinal: fillOrdinal,
        exec_price_e6: priceE6.toString(),
        at_mark: execPrice === 0n,
        fee_atoms: fee.atoms === null ? null : fee.atoms.toString(),
        dex,
        long_portfolio: longPfl,
        short_owner: shortOwner,
        short_portfolio: shortPfl,
      },
    }, FILL_INNER_BASE + fillOrdinal);
    fillOrdinal++;
  }

  // =====================================================================================================================
  // op 12 Liquidate: accounts [dex, market, victimPfl, liquidatorToken, mint, vault, tokenProgram, (mode 1: liqPfl, liqOwner(S))];
  // data [12] or [12, mode, reqQty u64 @2].
  // =====================================================================================================================
  function decodeLiquidate(l: Loc): void {
    const d = l.ix.data;
    const a = l.ix.accounts;
    const name = "Liquidate";
    if (!shape(l, name, 1, 7)) return;
    const mode = d.length >= 2 ? d[1] : 0;
    const reqQty = d.length >= 10 ? u64(d, 2) : 0n;
    const [dex, market, victimPfl, liqTok] = a;
    const vPre = readPortfolio(snap(victimPfl).pre);
    const vPost = readPortfolio(snap(victimPfl).post);
    const mk = readMarket(snap(market).post) ?? readMarket(snap(market).pre);
    if (!vPre || !vPost || !mk) return void unresolved(l, name, "victim portfolio before/after or market state not available");
    const legPre = vPre.legs.find((x) => x.market === market && x.side !== SIDE.FLAT);
    if (!legPre) return void unresolved(l, name, "victim has no open leg on this market in the PRE state");
    const legPost = vPost.legs.find((x) => x.market === market && x.side !== SIDE.FLAT);
    const closed = legPre.rawBasis - (legPost ? legPost.rawBasis : 0n);
    if (closed <= 0n) return void unresolved(l, name, "victim leg did not shrink");
    const fee = tokenChange(liqTok);
    const row: IndexerTradeRow = {
      slab_address: market,
      trader: vPre.owner,
      side: legPre.side === SIDE.LONG ? "long" : "short",
      size: closed.toString(),
      price: Number(mk.markPrice) / E6,
      fee: fee !== null && fee > 0n ? usd(fee) : 0,
      tx_signature: tx.signature,
      asset_index: 0,
      leg_index: LIQ_LEG_BASE + l.ixIndex * 100 + Math.min(liqOrdinal, 99),
      is_liquidation: true,
      size_provenance: null,
      created_at: blockTime ?? undefined,
    };
    liqOrdinal++;
    out.trades.push(row);
    if (fee === null) unresolved(l, name, "liquidator token balance change not in the transaction meta; fee written as 0", true);
    event(l, "liquidation", {
      slab_address: market,
      actor: vPre.owner,
      subject: victimPfl,
      amount: closed.toString(),
      detail: {
        mode,
        requested_qty: reqQty.toString(),
        closed_raw: closed.toString(),
        victim_side: legPre.side === SIDE.LONG ? "long" : "short",
        mark_price_e6: mk.markPrice.toString(),
        liquidator_fee_atoms: fee === null ? null : fee.toString(),
        liquidator_token: liqTok,
        takeover_portfolio: mode === 1 ? a[7] ?? null : null,
        takeover_owner: mode === 1 ? a[8] ?? null : null,
        victim_capital_before: vPre.capital.toString(),
        victim_capital_after: vPost.capital.toString(),
        dex,
      },
    });
  }

  // =====================================================================================================================
  // op 2 CreateMarket: accounts [dex, market, mint, oracleAuth]; data [2, initPrice@1, imBps@9, mmBps@17, liqFeeBps@25,
  // tradeFeeBps@33, maxMoveBps@41, maxOi@49, reserved@57, maxStaleness@65, minMm@73, (rewardRecipient@81, fundingCfg@113,
  // maxFrontBps u16 @121, insuranceAuth@123, bufferAuth@155)] (instructions.ts createMarket :117-145).
  // =====================================================================================================================
  function decodeCreateMarket(l: Loc): void {
    const d = l.ix.data;
    const a = l.ix.accounts;
    const name = "CreateMarket";
    if (!shape(l, name, 81, 4)) return;
    const [dex, market, mint, oracleAuth] = a;
    const initPrice = u64(d, 1);
    const imBps = u64(d, 9);
    const mmBps = u64(d, 17);
    const tradeFeeBps = u64(d, 33);
    if (!tx.feePayer) return void unresolved(l, name, "no fee payer to name as deployer");
    const post = readMarket(snap(market).post);
    const marketId = post ? post.marketId.toString() : null;
    const keyOpt = (off: number): string | null => (d.length >= off + 32 && d.subarray(off, off + 32).some((x) => x !== 0) ? keyAt(d, off) : null);
    const price = asNumber(initPrice);
    out.markets.push({
      marketId,
      row: {
        slab_address: market,
        // The Lean market has no base-token mint: this is the DEX's COLLATERAL mint. Identity (symbol/name/logo) comes from the
        // oracle feed and is resolved elsewhere; the defaults below are the indexer's "unknown" placeholders.
        mint_address: mint,
        symbol: "UNKNOWN",
        name: "Unknown Token",
        decimals: 6,
        // CreateMarket reads no signer (instructions.ts :117-120): the creator is ASSUMED to be the transaction's fee payer, which
        // is the same rule the Rust indexer uses (autoMarketFields.findSlabCreator: the signer of the creation transaction).
        deployer: tx.feePayer,
        oracle_authority: oracleAuth,
        initial_price_e6: price,
        max_leverage: imBps > 0n ? Math.max(1, Math.floor(10_000 / Number(imBps))) : 1,
        trading_fee_bps: Number(tradeFeeBps),
        lp_collateral: null,
        matcher_context: null,
        status: "active",
        logo_url: null,
      },
    });
    event(l, "market_created", {
      slab_address: market,
      actor: tx.feePayer,
      subject: dex,
      detail: {
        market_id: marketId,
        mint,
        oracle_auth: oracleAuth,
        init_price_e6: initPrice.toString(),
        im_bps: imBps.toString(),
        mm_bps: mmBps.toString(),
        liq_fee_bps: u64(d, 25).toString(),
        trade_fee_bps: tradeFeeBps.toString(),
        max_move_bps: u64(d, 41).toString(),
        max_oi: u64(d, 49).toString(),
        max_staleness: u64(d, 65).toString(),
        min_mm: u64(d, 73).toString(),
        reward_recipient: keyOpt(81),
        funding_cfg: d.length >= 121 ? u64(d, 113).toString() : "0",
        max_front_bps: d.length >= 123 ? (d[121] | (d[122] << 8)).toString() : "0",
        insurance_auth: keyOpt(123),
        buffer_auth: keyOpt(155),
      },
    });
  }

  // =====================================================================================================================
  // op 6 DepositCollateral: [dex, portfolio, depositor(S), sourceToken, mint, vault, tokenProgram], data [6, amount]
  // op 7 WithdrawCollateral: [dex, portfolio, owner(S), destToken, mint, vault, tokenProgram], data [7, amount]
  // =====================================================================================================================
  function decodeCollateralMove(l: Loc, deposit: boolean): void {
    const name = deposit ? "DepositCollateral" : "WithdrawCollateral";
    if (!shape(l, name, 9, 7)) return;
    const a = l.ix.accounts;
    const amount = u64(l.ix.data, 1);
    const vaultDelta = tokenChange(a[5]);
    // Cross-check the instruction amount against what the DEX vault token account really gained / lost.
    if (vaultDelta !== null && (deposit ? vaultDelta : -vaultDelta) !== amount) {
      return void unresolved(l, name, `instruction amount ${amount} != dex vault token balance change ${vaultDelta}`);
    }
    const owner = readPortfolio(snap(a[1]).post ?? snap(a[1]).pre)?.owner ?? null;
    event(l, deposit ? "collateral_deposit" : "collateral_withdraw", {
      actor: a[2],
      subject: a[1],
      amount: amount.toString(),
      detail: {
        dex: a[0],
        portfolio_owner: owner,
        [deposit ? "source_token" : "dest_token"]: a[3],
        vault: a[5],
        verified_by_token_delta: vaultDelta !== null,
      },
    });
  }

  // op 8 DepositInsurance / 9 WithdrawInsurance / 24 DepositBuffer / 25 WithdrawBuffer:
  // [dex, market, authority-or-depositor(S), token, mint, vault, tokenProgram], data [op, amount]
  function decodeMarketPoolMove(l: Loc, op: number): void {
    const name = CORE_NAMES[op];
    if (!shape(l, name, 9, 7)) return;
    const a = l.ix.accounts;
    const amount = u64(l.ix.data, 1);
    const deposit = op === CORE_OP.DepositInsurance || op === CORE_OP.DepositBuffer;
    const vaultDelta = tokenChange(a[5]);
    if (vaultDelta !== null && (deposit ? vaultDelta : -vaultDelta) !== amount) {
      return void unresolved(l, name, `instruction amount ${amount} != dex vault token balance change ${vaultDelta}`);
    }
    const kind: LeanEventKind =
      op === CORE_OP.DepositInsurance ? "insurance_deposit" : op === CORE_OP.WithdrawInsurance ? "insurance_withdraw" : op === CORE_OP.DepositBuffer ? "buffer_deposit" : "buffer_withdraw";
    event(l, kind, { slab_address: a[1], actor: a[2], amount: amount.toString(), detail: { dex: a[0], token: a[3], vault: a[5], verified_by_token_delta: vaultDelta !== null } });
  }

  // op 21 ClaimReward: [dex, market, rewardAuth(S), mint, vault, destToken, tokenProgram], data [21, amount] (0 = all)
  function decodeClaimReward(l: Loc): void {
    const name = "ClaimReward";
    if (!shape(l, name, 9, 7)) return;
    const a = l.ix.accounts;
    const requested = u64(l.ix.data, 1);
    const paid = tokenChange(a[5]);
    if (paid === null || paid <= 0n) return void unresolved(l, name, "paid amount not in the transaction's token balance changes (requested 0 = all)");
    event(l, "reward_claim", { slab_address: a[1], actor: a[2], amount: paid.toString(), detail: { dex: a[0], requested: requested.toString(), dest_token: a[5] } });
  }

  // op 17 ClaimResolved: [dex, market, portfolio]
  function decodeClaimResolved(l: Loc): void {
    if (!shape(l, "ClaimResolved", 1, 3)) return;
    const a = l.ix.accounts;
    const pre = readPortfolio(snap(a[2]).pre);
    const post = readPortfolio(snap(a[2]).post);
    event(l, "resolved_claim", {
      slab_address: a[1],
      subject: a[2],
      actor: (post ?? pre)?.owner ?? null,
      amount: pre && post && post.capital >= pre.capital ? (post.capital - pre.capital).toString() : null,
      detail: { dex: a[0] },
    });
  }

  // op 13 ClearDeadLeg: [dex, market, portfolio, ...other markets]
  function decodeClearDeadLeg(l: Loc): void {
    if (!shape(l, "ClearDeadLeg", 1, 3)) return;
    const a = l.ix.accounts;
    const pre = readPortfolio(snap(a[2]).pre);
    const post = readPortfolio(snap(a[2]).post);
    const legPre = pre?.legs.find((x) => x.market === a[1] && x.side !== SIDE.FLAT);
    const legPost = post?.legs.find((x) => x.market === a[1] && x.side !== SIDE.FLAT);
    event(l, "dead_leg_cleared", {
      slab_address: a[1],
      subject: a[2],
      actor: (pre ?? post)?.owner ?? null,
      amount: legPre ? (legPre.rawBasis - (legPost ? legPost.rawBasis : 0n)).toString() : null,
      detail: { dex: a[0], side: legPre ? (legPre.side === SIDE.LONG ? "long" : "short") : null },
    });
  }

  // op 19 CloseAccount: [account, authority(S), destination]; what was closed is read from the account's magic
  function decodeCloseAccount(l: Loc): void {
    if (!shape(l, "CloseAccount", 1, 3)) return;
    const a = l.ix.accounts;
    const pre = snap(a[0]).pre;
    const kind = pre && pre.length >= 4 ? (u32(pre, 0) === MAGIC.PORTFOLIO ? "portfolio" : u32(pre, 0) === MAGIC.MARKET ? "market" : "unknown") : null;
    event(l, "account_close", {
      slab_address: kind === "market" ? a[0] : null,
      subject: a[0],
      actor: a[1],
      detail: { account_kind: kind, destination: a[2], owner: kind === "portfolio" ? readPortfolio(pre)?.owner ?? null : null },
    });
  }

  // =====================================================================================================================
  // PercolatorVault: op 2 DepositVault [vault, receipt, depositor(S), sourceToken, ...] data [2, amount, minSharesOut];
  // op 3 WithdrawVault [vault, receipt, owner(S), destToken, ...] data [3, burn]; op 5 RequestWithdrawVault [vault, receipt,
  // owner(S), ...] data [5, shares]; op 6 CancelWithdrawVault [vault, receipt, owner(S)]  (percolator-vault.ts :190-258).
  // Mapped to the existing `lp_vault_events` shape so the Earn cost-basis fold and the KPI view kpi_lp_depositors_weekly read them.
  // =====================================================================================================================
  function decodeVault(l: Loc): void {
    const d = l.ix.data;
    const a = l.ix.accounts;
    const op = d[0];
    const name = VAULT_NAMES[op] ?? `vault op${op}`;
    const base = { signature: tx.signature, ixIndex: l.innerIndex < 0 ? l.ixIndex : 1000 * (l.ixIndex + 1) + l.innerIndex, slot: tx.slot, blockTime: tx.blockTime, programId: l.ix.programId, market: null, lpMint: null, domain: null } as const;
    const mk = (kind: LpVaultEvent["kind"], user: string, collateralAtoms: bigint, lpAmount: bigint | null): void => {
      out.lpVaultEvents.push({ ...base, kind, registry: a[0], user, collateralAtoms, lpAmount });
    };
    switch (op) {
      case VAULT_OP.DepositVault: {
        if (!shape(l, name, 17, 4)) return;
        const amount = u64(d, 1);
        const src = tokenChange(a[3]);
        if (src !== null && -src !== amount) return void unresolved(l, name, `instruction amount ${amount} != depositor token balance change ${src}`);
        const pre = readPvReceipt(snap(a[1]).pre);
        const post = readPvReceipt(snap(a[1]).post);
        // shares minted = receipt.shares POST - PRE (a fresh receipt has no PRE: 0). Not readable -> null (basis-unknown, never guessed).
        const minted = post ? post.shares - (pre ? pre.shares : 0n) : null;
        mk("deposit", a[2], amount, minted);
        break;
      }
      case VAULT_OP.WithdrawVault: {
        if (!shape(l, name, 9, 4)) return;
        const burn = u64(d, 1);
        const got = tokenChange(a[3]);
        if (got === null || got < 0n) return void unresolved(l, name, "payout (dest token balance change) not in the transaction meta");
        mk("execute_redeem", a[2], got, burn);
        break;
      }
      case VAULT_OP.RequestWithdrawVault:
        if (!shape(l, name, 9, 3)) return;
        mk("request_redeem", a[2], 0n, u64(d, 1));
        break;
      case VAULT_OP.CancelWithdrawVault: {
        if (!shape(l, name, 1, 3)) return;
        const pre = readPvReceipt(snap(a[1]).pre);
        void pre;
        mk("cancel_redeem", a[2], 0n, null);
        break;
      }
      case VAULT_OP.InitVault:
        if (shape(l, name, 1, 1)) event(l, "vault_init", { subject: a[0], actor: a[1] ?? null, detail: { dex: a[2] ?? null, vault_portfolio: a[3] ?? null } });
        break;
      default:
        // SetVaultMatcher / VaultTakeoverLiquidate / Request- and CancelVaultAmmExit: no user-visible money fact (UNHANDLED by design)
        out.ignored.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program: "vault", op, name });
    }
  }

  // =====================================================================================================================
  // Companion modules' own events (insurance tags 51-54, reward tags 41-44), read from the logs.
  // =====================================================================================================================
  function decodeCompanions(): void {
    const set = new Map<string, CompanionModule>();
    for (const [mod, ids] of [["reward", programs.reward], ["insurance", programs.insurance], ["riskController", programs.riskController], ["longTailVault", programs.longTailVault]] as const)
      for (const id of ids ?? []) set.set(id, mod);
    for (const e of decodeCompanionLog64(tx.logs, set)) {
      const insurance = e.module === "insurance";
      out.events.push({
        signature: tx.signature,
        ix_index: -1,
        inner_index: e.logIndex,
        kind: COMPANION_KIND[e.module],
        slab_address: null,
        actor: null,
        subject: null,
        amount: e.name === "EVT_INS_DEPOSIT" ? (e.fields.amount ?? null)?.toString() ?? null : e.name === "EVT_INS_WITHDRAW" ? (e.fields.payout ?? null)?.toString() ?? null : null,
        detail: { event: e.name, tag: e.tag, program: e.program, fields: Object.fromEntries(Object.entries(e.fields).map(([k, v]) => [k, v.toString()])) },
        slot: tx.slot,
        block_time: blockTime,
      });
    }
  }

  // ---- dispatch ----
  for (const l of locs) {
    if (!isCore(l)) continue;
    const op = l.ix.data[0];
    const name = CORE_NAMES[op] ?? `op${op}`;
    switch (op) {
      case CORE_OP.TradeWithMatcher:
        decodeTradeWithMatcher(l);
        break;
      case CORE_OP.Trade:
        decodeBilateralTrade(l);
        break;
      case CORE_OP.Liquidate:
        decodeLiquidate(l);
        break;
      case CORE_OP.InitDex:
        if (shape(l, name, 12, 4)) event(l, "dex_init", { subject: l.ix.accounts[0], actor: l.ix.accounts[1], detail: { mint: l.ix.accounts[2], vault: l.ix.accounts[3], decimals: l.ix.data[2], allow_freeze: l.ix.data[3] } });
        break;
      case CORE_OP.CreateMarket:
        decodeCreateMarket(l);
        break;
      case CORE_OP.InitPortfolio:
        if (shape(l, name, 1, 3)) event(l, "portfolio_open", { subject: l.ix.accounts[1], actor: l.ix.accounts[2], detail: { dex: l.ix.accounts[0] } });
        break;
      case CORE_OP.DepositCollateral:
      case CORE_OP.WithdrawCollateral:
        decodeCollateralMove(l, op === CORE_OP.DepositCollateral);
        break;
      case CORE_OP.DepositInsurance:
      case CORE_OP.WithdrawInsurance:
      case CORE_OP.DepositBuffer:
      case CORE_OP.WithdrawBuffer:
        decodeMarketPoolMove(l, op);
        break;
      case CORE_OP.ClaimReward:
        decodeClaimReward(l);
        break;
      case CORE_OP.SetPortfolioMatcher:
        if (shape(l, name, 1, 2)) event(l, "matcher_bound", { subject: l.ix.accounts[0], actor: l.ix.accounts[1], detail: { matcher_ctx: l.ix.accounts[2] ?? null, unbind: l.ix.accounts.length < 3 } });
        break;
      case CORE_OP.StartWindDown:
        if (shape(l, name, 1, 1)) event(l, "market_winddown", { slab_address: l.ix.accounts[0] });
        break;
      case CORE_OP.ResolveMarket:
        if (shape(l, name, 1, 2)) event(l, "market_resolved", { slab_address: l.ix.accounts[1], detail: { dex: l.ix.accounts[0] } });
        break;
      case CORE_OP.ClaimResolved:
        decodeClaimResolved(l);
        break;
      case CORE_OP.ClearDeadLeg:
        decodeClearDeadLeg(l);
        break;
      case CORE_OP.CloseAccount:
        decodeCloseAccount(l);
        break;
      case CORE_OP.UpdateOracle:
      case CORE_OP.RefreshLeg:
        // Price ticks and per-slot leg settlement: high volume, no user-visible fact. Deliberately not stored.
        out.ignored.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program: "core", op, name });
        break;
      default:
        unresolved(l, name, `core op ${op} is not a live Core opcode (123 invalidInstruction on chain) or is not decoded`);
    }
  }
  if (programs.vault) {
    for (const l of locs) {
      if (programs.vault.has(l.ix.programId) && l.ix.data.length >= 1) decodeVault(l);
    }
  }
  decodeCompanions();

  // A fill / liquidation the decoder could not prove leaves a marker so the position can be reconciled from account state later
  // (the v2.2 `events_unknown` idea): unknown is never recorded as "no fill".
  for (const u of out.unresolved) {
    if (u.rowWritten || !FILL_LIKE_OPS.has(u.op)) continue;
    out.events.push({
      signature: tx.signature,
      ix_index: u.ixIndex,
      inner_index: u.innerIndex,
      kind: "unresolved_fill",
      slab_address: null,
      actor: null,
      subject: null,
      amount: null,
      detail: { op: u.op, reason: u.reason },
      slot: tx.slot,
      block_time: blockTime,
    });
  }
  return out;
}

const FILL_LIKE_OPS: ReadonlySet<string> = new Set(["TradeWithMatcher", "Trade", "Liquidate"]);
