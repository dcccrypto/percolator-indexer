/**
 * rewrite-v1: the Core ops whose instruction data or account lists differ from the older Core (percolator-lean `rw/devnet-core`,
 * `Percolator/Core/Impl/*.lean`). decode.ts keeps everything that did not change (money in and out, portfolio open, wind-down clear,
 * claims, the companion programs) and hands each Core instruction here first. Same evidence rules: no row without proof.
 *
 *   2  CreateMarket     [dex, market, mint, oracle]  data 209 B, NO initial price
 *   11 Trade            [dex, buyerPfl, sellerPfl, buyer(S), seller(S), markets..]  data [11] + 18 B per market [buyerOnly, sellerOnly, qty, price]
 *   23 TradeWithMatcher [dex, takerPfl, taker(S), makerPfl, matcher, ctx, ixSysvar, markets..]  data [23] + 18 B per market [onlyReduce, buys, qty, limit]
 *   12 Liquidate        [dex, portfolio, ..its markets]  closes what the free money cannot pay; nobody is paid for it
 *   15 Takeover         [dex, loserPfl, takerPfl, taker(S), markets..]  data [15] + u64 contracts per market, one of them not 0
 *   14 16 17 19 22 26   no dex account
 */
import { POSITION_CHANGING_OPS, RW_CORE_OP, RwReqOff, RwReqRow, SIDE, keyAt, readCtxQuotes, readRwMarket, u64 } from "./layout.js";
import { classifyRcFill, type SolLog64Event } from "./events.js";
import { PublicKey } from "@solana/web3.js";
import { RC_FAST_FILL, signedOrder } from "./seats.js";
import type { Loc } from "./decode.js";
import type { AccountSnap, LeanDecoded, LeanEventKind, LeanEventRow, LeanIx, LeanPrograms, LeanTx } from "./types.js";

const E6 = 1_000_000;
const LIQ_LEG_BASE = 1000;
const FILL_INNER_BASE = 1_000_000;
const SYSTEM_PROGRAM = "11111111111111111111111111111111";
const LAUNCHER_LAUNCH_MARKET = 1;
const RC_TRADE_OP = 1;
/**
 * The RiskController ops that close seats by Core Trade (PoolOrders.lean `handleSettleClose`, `closeSeats`, `closeTwo`); neither data nor accounts hold size or price.
 *   16 SettleClose [rcfg, core, dex, market, lpPfl, rcPda, pfl, seat, rec, relayCfg, price]          the owner's wish, or a close that op 21 (CloseWinner) asked for: an ordinary close
 *   22 CloseUnder  [rcfg, core, dex, market, lpPfl, rcPda, relayCfg, source, 1..8 x (pfl, seat, rec)] seats under their margin, against the pool (or by Core Op 12): a LIQUIDATION
 *   23 CloseTwo    as 22 with two triples, a long seat that sells to a short seat: a side too large for the pool, no margin was missed: an ordinary (forced) close
 * Op 21 itself only marks the seat and calls nothing.
 */
const POOL_CLOSE: Readonly<Record<number, string>> = { 16: "SettleClose", 22: "CloseUnder", 23: "CloseTwo" };
const CLOSE_UNDER = 22, CLOSE_TWO = 23;

/** the (portfolio, seat) pairs that a close names, or null when the account list is not that op's */
function closeSeats(rc: LeanIx): { pfl: string; seat: string }[] | null {
  const a = rc.accounts, op = rc.data[0];
  if (op === 16) return a.length >= 11 ? [{ pfl: a[6], seat: a[7] }] : null;
  const n = (a.length - 8) / 3;
  if (!Number.isInteger(n) || (op === CLOSE_TWO ? n !== 2 : n < 1 || n > 8)) return null;
  return Array.from({ length: n }, (_, i) => ({ pfl: a[8 + 3 * i], seat: a[9 + 3 * i] }));
}
const SHARED = "another Core instruction of this transaction names the same portfolio: the closed size is not attributable to this call";

export interface RewriteContext {
  tx: LeanTx;
  programs: LeanPrograms;
  locs: readonly Loc[];
  out: LeanDecoded;
  snap: (key: string | undefined) => AccountSnap;
  shape: (l: Loc, name: string, minData: number, minAccounts: number) => boolean;
  unresolved: (l: Loc, op: string, reason: string, rowWritten?: boolean, extra?: Pick<LeanDecoded["unresolved"][number], "scope" | "matcher" | "seat" | "unknown">) => void;
  event: (l: Loc, kind: LeanEventKind, e: Partial<Pick<LeanEventRow, "slab_address" | "actor" | "subject" | "amount" | "detail">>, innerIndex?: number) => void;
  feeOf: (market: string) => { atoms: bigint | null; why: string | null };
  coreWords: (l: Loc) => bigint[] | null;
  isRc: (ix: LeanIx | null | undefined) => boolean;
  /** the log events of exactly this instruction's frame */
  frameEvents: (l: Loc) => SolLog64Event[];
  /** the log is whole: a line that is not there was not logged */
  logsReliable: boolean;
  /** the proven wallet of a RiskController seat, or null; `signer` = who signed the order, the wallet or a trading key */
  seatWallet: (seat: string, rcProgram: string, rcCfg: string, signer: string) => string | null;
  /** who a portfolio's owner stands for: the wallet if the owner is a seat, else the owner */
  holderOf: (l: Loc, owner: string) => string;
  /** from the record of earlier transactions (PositionContext); null = not on record / does not follow from it */
  ownerOfPortfolio: (portfolio: string) => string | null;
  heldSide: (portfolio: string, market: string, size: bigint | null) => "long" | "short" | null;
  blockTime: string | null;
  /** take `n` numbers for the rows of one Core call and return the first. Taken before it is known whether the call can be read: a row's key must be the same when the transaction is decoded again and more of it can be read */
  nextFill: (n: number) => number;
  nextLiq: (n: number) => number;
}

interface Fill {
  l: Loc;
  op: "Trade" | "TradeWithMatcher";
  market: string;
  trader: string;
  portfolio: string;
  buys: boolean;
  qty: bigint;
  priceE6: bigint;
  detail: Record<string, unknown>;
  ordinal: number;
  /** the pool closed it for missing margin: the row's side is then that of the closed position, as for every liquidation row */
  liquidation?: boolean;
}

/** one market of a Core Trade's data; `a` / `b`: the buyer / seller only reduces */
interface TradeRow { market: string; a: number; b: number; qty: bigint; price: bigint }

/** Returns a function that decodes `l` and answers true, or answers false for the ops decode.ts reads itself. */
export function rewriteCoreHandlers(c: RewriteContext): (l: Loc) => boolean {
  const { tx, programs, out } = c;

  const fill = (f: Fill): void => {
    const ordinal = f.ordinal;
    let fee = c.feeOf(f.market);
    if (fee.atoms === null) {
      // a market without a trade fee needs no measurement
      const m = readRwMarket(c.snap(f.market).pre) ?? readRwMarket(c.snap(f.market).post);
      if (m && m.tradeFeeBps === 0n) fee = { atoms: 0n, why: null };
    }
    out.trades.push({
      slab_address: f.market,
      trader: f.trader,
      side: f.buys !== !!f.liquidation ? "long" : "short",
      size: f.qty.toString(),
      price: Number(f.priceE6) / E6,
      fee: fee.atoms === null ? 0 : Number(fee.atoms) / E6,
      tx_signature: tx.signature,
      asset_index: 0,
      leg_index: ordinal,
      is_liquidation: !!f.liquidation,
      size_provenance: f.op === "TradeWithMatcher" ? "matcher_exact" : "legacy_unverified",
      created_at: c.blockTime ?? undefined,
    });
    if (fee.atoms === null) c.unresolved(f.l, f.op, `fee not attributed (${fee.why}); trades.fee written as 0`, true);
    c.event(f.l, "fill", {
      slab_address: f.market,
      actor: f.trader,
      subject: f.portfolio,
      amount: f.qty.toString(),
      detail: { op: f.op, fill_ordinal: ordinal, exec_price_e6: f.priceE6.toString(), fill_qty: f.qty.toString(), fee_atoms: fee.atoms === null ? null : fee.atoms.toString(), ...f.detail },
    }, FILL_INNER_BASE + ordinal);
    // `by_trade`: an ordinary Core Trade, so it moves no other position (netPosition) and is counted through its `fill` event
    if (f.liquidation) c.event(f.l, "liquidation", {
      slab_address: f.market,
      actor: f.trader,
      subject: f.portfolio,
      amount: f.qty.toString(),
      detail: { by_trade: true, victim_side: f.buys ? "short" : "long", exec_price_e6: f.priceE6.toString(), ...f.detail },
    }, 2 * FILL_INNER_BASE + ordinal); // apart from the keys of Core Op 12 in the same call
  };

  /** the per-market rows of a trade's data, or null when the data and the account list do not fit */
  const orders = (l: Loc, name: string, first: number, portfolios: string[]) => {
    const d = l.ix.data, markets = l.ix.accounts.slice(first);
    if (markets.length < 1 || markets.length > 16 || d.length !== 1 + 18 * markets.length) {
      c.unresolved(l, name, `unexpected shape: ${d.length} data bytes / ${l.ix.accounts.length} accounts`, false, { scope: { slab: null, portfolios } });
      return null;
    }
    return markets.map((market, i) => {
      const o = 1 + 18 * i;
      return { market, a: d[o], b: d[o + 1], qty: u64(d, o + 2), price: u64(d, o + 10) };
    });
  };

  function trade(l: Loc): void {
    const a = l.ix.accounts;
    const rows = orders(l, "Trade", 5, [a[1], a[2]]);
    if (!rows) return;
    const [dex, buyerPfl, sellerPfl, buyer, seller] = a;
    const traded = rows.filter((r) => r.qty > 0n);
    const scope = { slab: traded.length === 1 ? traded[0].market : null, portfolios: [buyerPfl, sellerPfl] }, first = c.nextFill(traded.length);
    if (l.parent && c.isRc(l.parent)) return void (l.parent.data[0] === RC_FAST_FILL.op ? fastFill : POOL_CLOSE[l.parent.data[0]] ? poolClose : riskControllerTrade)(l, l.parent, rows, scope, first);
    if (l.parent && !programs.core.has(l.parent.programId)) {
      return void c.unresolved(l, "Trade", `Core Trade reached by CPI from ${l.parent.programId}: trader not attributable`, false, { scope });
    }
    for (const [j, r] of traded.entries()) {
      let priceE6 = r.price;
      if (priceE6 === 0n) {
        const m = readRwMarket(c.snap(r.market).pre); // only the pre-trade state is the mark at the trade
        if (!m || m.markPrice === 0n) {
          c.unresolved(l, "Trade", "price 0 (= at mark) and no pre-trade market state to read the mark from", false, { scope: { ...scope, slab: r.market } });
          continue;
        }
        priceE6 = m.markPrice;
      }
      // one row per fill, the buyer's (volume is not doubled)
      fill({ l, ordinal: first + j, op: "Trade", market: r.market, trader: buyer, portfolio: buyerPfl, buys: true, qty: r.qty, priceE6, detail: {
        dex, at_mark: r.price === 0n, long_portfolio: buyerPfl, long_owner: buyer, short_portfolio: sellerPfl, short_owner: seller,
        buyer_only_reduces: r.a !== 0, seller_only_reduces: r.b !== 0,
      } });
    }
  }

  /**
   * RiskController v9 Op 1 Trade -> Core Op 11. RC accounts [rcfg, core, dex, market, lpPortfolio, rcPda, takerPortfolio, takerOwner(S), takerRec, sys, ..others],
   * data [1, takerBuys, pos, flags, 0 x4, qty u64 @8, limitPx u64 @16]. One side of the Core trade is the RC's own portfolio, so the row is the TAKER's.
   */
  function riskControllerTrade(l: Loc, rc: LeanIx, rows: TradeRow[], scope: { slab: string | null; portfolios: string[] }, ordinal: number): void {
    const [dex, buyerPfl, sellerPfl, buyer, seller] = l.ix.accounts;
    const refuse = (why: string) => c.unresolved(l, "Trade", why, false, { scope });
    if (rc.data[0] !== RC_TRADE_OP || rc.data.length < 24 || rc.accounts.length < 10) return void refuse(`Core Trade under RiskController op ${rc.data[0]} with ${rc.data.length} data bytes / ${rc.accounts.length} accounts: not a known RC trade`);
    const [rcCfg, , , market, lpPfl, rcPda, takerPfl, takerOwner] = rc.accounts;
    const takerBuys = rc.data[1] === 1;
    const traded = rows.filter((r) => r.qty > 0n);
    if (traded.length !== 1 || traded[0].market !== market || (takerBuys ? buyerPfl : sellerPfl) !== takerPfl || (takerBuys ? buyer : seller) !== takerOwner || (takerBuys ? seller : buyer) !== rcPda) {
      return void refuse("the Core call does not match its RiskController Trade (market, taker portfolio, owner or rcPda disagree)");
    }
    const frame = c.frameEvents(c.locs.find((x) => x.ix === rc)!);
    const logged = classifyRcFill(frame);
    const { qty, price } = traded[0];
    let priceE6 = price;
    if (priceE6 === 0n) {
      const m = readRwMarket(c.snap(market).pre);
      if (!m || m.markPrice === 0n) return void refuse("price 0 (= at mark) and no pre-trade market state to read the mark from");
      priceE6 = m.markPrice;
    }
    if (logged.fill && (logged.fill.qty !== qty || logged.fill.px !== priceE6 && price !== 0n || logged.fill.takerBuys !== takerBuys)) {
      return void refuse(`EVT_FILL (qty ${logged.fill.qty}, px ${logged.fill.px}, buys ${logged.fill.takerBuys}) != Core Trade (qty ${qty}, px ${price}, takerBuys ${takerBuys})`);
    }
    const route = frame.find((e) => e.tag === 161);
    const gate = logged.gate;
    fill({ l, ordinal, op: "Trade", market, trader: takerOwner, portfolio: takerPfl, buys: takerBuys, qty, priceE6, detail: {
      dex, via: "RiskController", rc_program: rc.programId, rc_cfg: rcCfg, taker_buys: takerBuys, taker_portfolio: takerPfl, lp_portfolio: lpPfl, rc_pda: rcPda,
      long_portfolio: buyerPfl, short_portfolio: sellerPfl, reduce_only: (rc.data[3] & 1) === 1, requested_qty: u64(rc.data, 8).toString(), limit_px_e6: u64(rc.data, 16).toString(),
      evt_fill_seen: logged.fill !== null, util_fee_bps: logged.fill ? logged.fill.utilFeeBps.toString() : null,
      evt_gate: gate ? { w_after: gate.wAfter.toString(), n_cap: gate.nCap.toString(), rc_long: gate.rcLong.toString(), rc_short: gate.rcShort.toString() } : null,
      covered_exit: route ? route.fields.coveredExit === 1n : null,
    } });
  }

  /**
   * RiskController Op 14 FastFill -> Core Op 11 (PoolOrders.lean `handleFastFill`; layout at RC_FAST_FILL). The FastFill itself says neither side, size nor price:
   *   side, size, price   the Core call's own data: Core trades exactly that or fails
   *   the order           the Ed25519 instruction at index 0: seat, number, side, reduce-only, the size asked for (a reduce-only order is cut to the position) and the worst price
   *   check               EVT_ORDER, the last line that the FastFill logs: order number, price, size, covered exit
   *   trader              the seat's wallet, which the FastFill does not name (decode.ts `seatWallet`)
   * All of them must agree, or there is no row. No wallet, no row either: a seat is not a wallet.
   */
  function fastFill(l: Loc, rc: LeanIx, rows: TradeRow[], scope: { slab: string | null; portfolios: string[] }, ordinal: number): void {
    const [dex, buyerPfl, sellerPfl, buyer, seller] = l.ix.accounts;
    const refuse = (why: string, extra: Pick<LeanDecoded["unresolved"][number], "seat"> = {}) => c.unresolved(l, "Trade", why, false, { scope, ...extra });
    if (rc.data.length !== RC_FAST_FILL.dataLen || rc.accounts.length < RC_FAST_FILL.minAccounts) return void refuse(`RiskController FastFill with ${rc.data.length} data bytes / ${rc.accounts.length} accounts (need ${RC_FAST_FILL.dataLen} / ${RC_FAST_FILL.minAccounts}): not a known RC trade`);
    const [rcCfg, , rcDex, market, lpPfl, rcPda, takerPfl, seat] = rc.accounts;
    const takerBuys = buyerPfl === takerPfl;
    const [r] = rows;
    if (rows.length !== 1 || r.qty === 0n || r.price === 0n || rcDex !== dex || r.market !== market || (takerBuys ? sellerPfl : buyerPfl) !== lpPfl || (takerBuys ? buyerPfl : sellerPfl) !== takerPfl || (takerBuys ? buyer : seller) !== seat || (takerBuys ? seller : buyer) !== rcPda) {
      return void refuse("the Core call does not match its FastFill (dex, market, portfolios, seat or rcPda disagree, or no size or price)");
    }
    const { qty, price } = r;
    const order = signedOrder(tx);
    if (!order) return void refuse("FastFill without a signed order at instruction 0");
    if (order.seat !== seat) return void refuse(`the signed order is for seat ${order.seat}, the fill is seat ${seat}'s`);
    if (order.buys !== takerBuys || r.a !== (takerBuys && order.reduceOnly ? 1 : 0) || r.b !== (!takerBuys && order.reduceOnly ? 1 : 0) || (order.reduceOnly ? qty > order.qty : qty !== order.qty) || (takerBuys ? price > order.worst : price < order.worst)) {
      return void refuse(`signed order (buys ${order.buys}, reduce-only ${order.reduceOnly}, qty ${order.qty}, worst ${order.worst}) != Core Trade (buys ${takerBuys}, qty ${qty}, px ${price}, reduces ${r.a}/${r.b})`);
    }
    const frame = c.frameEvents(c.locs.find((x) => x.ix === rc)!);
    const said = frame.filter((e) => e.tag === 170).map((e) => e.fields);
    if (said.length > 1 || (said.length === 0 && c.logsReliable)) return void refuse(`FastFill logged ${said.length} EVT_ORDER lines, not 1`);
    const evt = said.length ? said[0] : null;
    if (evt && (evt.orderNumber !== order.number || evt.price !== price || evt.qty !== qty)) {
      return void refuse(`EVT_ORDER (number ${evt.orderNumber}, px ${evt.price}, qty ${evt.qty}) != signed order ${order.number} and Core Trade (px ${price}, qty ${qty})`);
    }
    const wallet = c.seatWallet(seat, rc.programId, rcCfg, order.key);
    if (!wallet) return void refuse(`the wallet of seat ${seat} is not known (a trading key signed, no recorded transaction names the wallet, and the seat account was not read or is closed)`, { seat: { address: seat, rcProgram: rc.programId } });
    const { gate } = classifyRcFill(frame);
    fill({ l, ordinal, op: "Trade", market, trader: wallet, portfolio: takerPfl, buys: takerBuys, qty, priceE6: price, detail: {
      dex, via: "FastFill", seat, rc_program: rc.programId, rc_cfg: rcCfg, taker_buys: takerBuys, taker_portfolio: takerPfl, lp_portfolio: lpPfl, rc_pda: rcPda,
      long_portfolio: buyerPfl, short_portfolio: sellerPfl, order_number: order.number.toString(), order_key: order.key, reduce_only: order.reduceOnly, requested_qty: order.qty.toString(), limit_px_e6: order.worst.toString(),
      evt_fill_seen: evt !== null, evt_gate: gate ? { w_after: gate.wAfter.toString(), n_cap: gate.nCap.toString(), rc_long: gate.rcLong.toString(), rc_short: gate.rcShort.toString() } : null,
      covered_exit: evt ? evt.coveredExit === 1n : null,
    } });
  }

  /**
   * One Core Trade of a SettleClose / CloseUnder / CloseTwo: one row. Side, size and price are the Core call's; the trader is the seat's wallet. Against the pool the
   * row is the seat's; of two seats (op 23) it is the buyer's, the short one, as for a plain Trade, so that the volume counts once.
   */
  function poolClose(l: Loc, rc: LeanIx, rows: TradeRow[], scope: { slab: string | null; portfolios: string[] }, ordinal: number): void {
    const [dex, buyerPfl, sellerPfl, buyer, seller] = l.ix.accounts;
    const op = rc.data[0], name = POOL_CLOSE[op];
    const refuse = (why: string, extra: Pick<LeanDecoded["unresolved"][number], "seat"> = {}) => c.unresolved(l, "Trade", why, false, { scope, ...extra });
    const seats = closeSeats(rc);
    if (!seats) return void refuse(`RiskController ${name} with ${rc.accounts.length} accounts: not a known close`);
    const [rcCfg, , rcDex, market, lpPfl, rcPda] = rc.accounts;
    const is = (pfl: string, owner: string) => seats.find((x) => x.pfl === pfl && x.seat === owner);
    const two = op === CLOSE_TWO;
    const longSeat = is(sellerPfl, seller), shortSeat = is(buyerPfl, buyer); // op 23: who sells and who buys
    const taker = two ? (longSeat === seats[0] && shortSeat === seats[1] ? shortSeat : undefined)
      : shortSeat && sellerPfl === lpPfl && seller === rcPda ? shortSeat : longSeat && buyerPfl === lpPfl && buyer === rcPda ? longSeat : undefined;
    const [r] = rows;
    if (!taker || rows.length !== 1 || r.qty === 0n || r.price === 0n || rcDex !== dex || r.market !== market) {
      return void refuse(`the Core call does not match its ${name} (dex, market, portfolios, seats or rcPda disagree, or no size or price)`);
    }
    const takerBuys = taker.pfl === buyerPfl;
    const wallet = c.seatWallet(taker.seat, rc.programId, rcCfg, "");
    if (!wallet) return void refuse(`the wallet of seat ${taker.seat} is not known (no recorded transaction names the wallet, and the seat account was not read or is closed)`, { seat: { address: taker.seat, rcProgram: rc.programId } });
    fill({ l, ordinal, op: "Trade", market, trader: wallet, portfolio: taker.pfl, buys: takerBuys, qty: r.qty, priceE6: r.price, liquidation: op === CLOSE_UNDER, detail: {
      dex, via: name, seat: taker.seat, rc_program: rc.programId, rc_cfg: rcCfg, taker_buys: takerBuys, taker_portfolio: taker.pfl,
      long_portfolio: buyerPfl, short_portfolio: sellerPfl,
      // the other side's leg moved with no row of its own
      ...(two ? { other_portfolio: sellerPfl, other_seat: longSeat!.seat, other_wallet: c.seatWallet(longSeat!.seat, rc.programId, rcCfg, "") } : { lp_portfolio: lpPfl, rc_pda: rcPda }),
    } });
  }

  function tradeWithMatcher(l: Loc): void {
    const name = "TradeWithMatcher";
    const a = l.ix.accounts;
    const rows = orders(l, name, 7, [a[1], a[3]]);
    if (!rows) return;
    const [dex, takerPfl, taker, makerPfl, matcherProg, matcherCtx] = a;
    const traded = rows.filter((r) => r.qty > 0n);
    if (traded.length === 0) return;
    const scope = { slab: traded.length === 1 ? traded[0].market : null, portfolios: [takerPfl, makerPfl] }, first = c.nextFill(traded.length);
    const refuse = (why: string, extra: Pick<LeanDecoded["unresolved"][number], "matcher"> = {}) => c.unresolved(l, name, why, false, { scope, ...extra });
    const req = l.after.find((x) => x.programId === matcherProg && x.data.length === RwReqOff.rowsBase + RwReqOff.rowStride * traded.length && x.data[RwReqOff.tag] === 2 && x.data[RwReqOff.count] === traded.length);
    if (!req) return void refuse("matcher CPI request not found in the transaction's inner instructions");
    const number = u64(req.data, RwReqOff.number);
    // the answer is only this call's if nothing else in the transaction called the matcher on this account
    if (c.locs.filter((x) => x.ix.programId === matcherProg && x.ix.accounts.includes(matcherCtx)).length !== 1) return void refuse("another call in this transaction writes the same matcher account");
    const ctx = c.snap(matcherCtx);
    const quotes = readCtxQuotes(ctx.post, traded.length);
    if (!quotes) return void refuse("matcher account after the call is not available or not a valid answer", { matcher: { ctx: matcherCtx, program: matcherProg, request: req.data } });
    if (quotes.seq !== number) return void refuse(`matcher answer number ${quotes.seq} != this request's ${number} (rewritten since)`);
    const before = readCtxQuotes(ctx.pre, 0);
    if (before && before.seq + 1n !== number) return void refuse(`matcher number before the call ${before.seq} + 1 != request number ${number}`);
    traded.forEach((r, j) => {
      const q = quotes.quotes[j];
      const buys = r.b !== 0;
      // what Core itself requires of an answer: 0 < size <= asked, price within the taker's limit
      if (q.execPrice <= 0n || q.fillQty <= 0n || q.fillQty > r.qty || (buys ? q.execPrice > r.price : q.execPrice < r.price)) {
        return void c.unresolved(l, name, `answer (${q.execPrice}, ${q.fillQty}) violates the Core's own checks (qty ${r.qty}, limit ${r.price})`, false, { scope: { ...scope, slab: r.market } });
      }
      fill({ l, ordinal: first + j, op: name, market: r.market, trader: taker, portfolio: takerPfl, buys, qty: q.fillQty, priceE6: q.execPrice, detail: {
        dex, taker_is_buying: buys, requested_qty: r.qty.toString(), limit_price_e6: r.price.toString(),
        mark_price_e6: u64(req.data, RwReqOff.rowsBase + RwReqOff.rowStride * j + RwReqRow.mark).toString(),
        matcher_seq: number.toString(), taker_portfolio: takerPfl, lp_portfolio: makerPfl, matcher_program: matcherProg, matcher_ctx: matcherCtx,
      } });
    });
  }

  /**
   * The row of a position that Core Op 12 or 15 closed. Core logs nothing about it. ONE rule: size and side are written only when they follow from the transaction itself (the controller's log line)
   * or from the fills that this file has recorded without a gap before it (`heldSide`). Otherwise the row stands with size / side null, and an `unresolved_fill` beside it says which (`detail.unknown`).
   * No account that a node shows decides it.
   */
  const closeRow = (l: Loc, n: number, x: { portfolio: string; market: string; trader: string; size: bigint | null; side: "long" | "short" | null; portfolios: string[]; why: string[]; detail: Record<string, unknown> }): void => {
    const s = c.snap(x.market), mark = s.mark ?? readRwMarket(s.pre)?.markPrice ?? 0n, unknown = [...(x.size === null ? ["size"] : []), ...(x.side === null ? ["side"] : [])], leg = LIQ_LEG_BASE + l.ixIndex * 100 + n;
    out.trades.push({
      slab_address: x.market,
      trader: x.trader,
      side: x.side,
      size: x.size === null ? null : x.size.toString(),
      price: mark > 0n ? Number(mark) / E6 : null, // null: the price in force is not proven (live.ts)
      fee: 0,
      tx_signature: tx.signature,
      asset_index: 0,
      leg_index: leg, // `n` counts through the whole transaction, so it needs no cap: a later call's numbers are all higher
      is_liquidation: true,
      size_provenance: null,
      created_at: c.blockTime ?? undefined,
    });
    c.event(l, "liquidation", {
      slab_address: x.market,
      actor: x.trader,
      subject: x.portfolio,
      amount: x.size === null ? null : x.size.toString(),
      detail: { victim_side: x.side, mark_price_e6: mark > 0n ? mark.toString() : null, leg_index: leg, call_inner: l.innerIndex, ...x.detail },
    }, FILL_INNER_BASE + n);
    if (unknown.length) c.unresolved(l, "Liquidate", x.why.join("; "), false, { scope: { slab: x.market, portfolios: x.portfolios }, unknown });
  };
  /** another Core call of this transaction moves positions of the same portfolio: what it held before this call is not what it held before the transaction */
  const shared = (l: Loc, portfolio: string) => c.locs.some((x) => x !== l && programs.core.has(x.ix.programId) && POSITION_CHANGING_OPS.has(x.ix.data[0]) && x.ix.accounts.includes(portfolio));
  const NO_SIDE = "the side does not follow from the fills recorded before it";

  function liquidate(l: Loc): void {
    if (!c.shape(l, "Liquidate", 1, 3)) return;
    const [dex, portfolio, ...markets] = l.ix.accounts, n = c.nextLiq(markets.length), market = markets[0];
    const scope = { slab: markets.length === 1 ? market : null, portfolios: [portfolio] };
    // CloseUnder liquidates a seat that owes more than it has: the call names the seat, and without its wallet there is no row
    const rc = l.parent && c.isRc(l.parent) && l.parent.data[0] === CLOSE_UNDER ? l.parent : null;
    if (!rc) {
      // somebody's own call: nothing says what it closed. Of several markets not even in which of them, and beside another call not that it was this one
      const owner = c.ownerOfPortfolio(portfolio), why = markets.length !== 1 ? "a Core Op 12 over several markets: nothing says in which of them it closed a position" : shared(l, portfolio) ? SHARED : !owner ? "the owner of the portfolio is not on record" : null;
      if (why !== null) return void c.unresolved(l, "Liquidate", why, false, { scope });
      return closeRow(l, n, { portfolio, market, trader: c.holderOf(l, owner!), size: null, side: null, portfolios: [portfolio], why: ["a Core Op 12 outside the RiskController: nothing says the size or the side"], detail: { dex, mode: "broke" } });
    }
    const seat = closeSeats(rc)?.find((x) => x.pfl === portfolio)?.seat, wallet = seat ? c.seatWallet(seat, rc.programId, rc.accounts[0], "") : null;
    if (!seat || !wallet || markets.length !== 1) {
      return void c.unresolved(l, "Liquidate", !seat ? "CloseUnder names no seat for this portfolio" : !wallet ? `the wallet of seat ${seat} is not known` : "a Core Op 12 over several markets", false, { scope, ...(seat && !wallet ? { seat: { address: seat, rcProgram: rc.programId } } : {}) });
    }
    const first8 = Buffer.from(new PublicKey(portfolio).toBytes()).readBigUInt64LE(0);
    // the controller writes one line for each seat, in the order of its calls: the k-th line is the k-th Core Op 12's
    const line = c.frameEvents(c.locs.find((x) => x.ix === rc)!).filter((e) => e.name === "EVT_UNDER" && e.fields.how === 2n)[c.locs.filter((x) => x.parent === rc && x.ix.data[0] === l.ix.data[0]).indexOf(l)];
    const size = line && line.fields.portfolio === first8 && line.fields.qty > 0n ? line.fields.qty : null, side = shared(l, portfolio) ? null : c.heldSide(portfolio, market, size);
    closeRow(l, n, { portfolio, market, trader: wallet, size, side, portfolios: [portfolio], why: [...(size === null ? ["the log is cut before the controller's line with the size, or missing"] : []), ...(side === null ? [NO_SIDE] : [])], detail: { dex, mode: "broke", via: "CloseUnder", seat } });
  }

  function takeover(l: Loc): void {
    const d = l.ix.data;
    const [dex, loser, takerPfl, taker, ...markets] = l.ix.accounts, n = c.nextLiq(1);
    const asked = markets.length >= 1 && d.length === 1 + 8 * markets.length ? markets.map((market, i) => ({ market, qty: u64(d, 1 + 8 * i) })).filter((x) => x.qty > 0n) : [];
    if (asked.length !== 1) return void c.unresolved(l, "Liquidate", `takeover of unexpected shape: ${d.length} data bytes / ${l.ix.accounts.length} accounts`, false, { scope: { slab: null, portfolios: [loser, takerPfl] } });
    const { market, qty } = asked[0], owner = c.ownerOfPortfolio(loser), side = shared(l, loser) ? null : c.heldSide(loser, market, null);
    if (!owner) return void c.unresolved(l, "Liquidate", "the owner of the portfolio is not on record", false, { scope: { slab: market, portfolios: [loser, takerPfl] } });
    closeRow(l, n, { portfolio: loser, market, trader: c.holderOf(l, owner), size: null, side, portfolios: [loser, takerPfl], why: ["a takeover closes what Core works out, which can be less than was asked for", ...(side === null ? [NO_SIDE] : [])], detail: { dex, mode: "takeover", requested_qty: qty.toString(), takeover_portfolio: takerPfl, takeover_owner: taker } });
  }

  function createMarket(l: Loc): void {
    const d = l.ix.data, a = l.ix.accounts, name = "CreateMarket";
    if (!c.shape(l, name, 209, 4)) return;
    const [dex, market, mint, oracleAuth] = a;
    const imBps = u64(d, 1);
    const tradeFeeBps = u64(d, 25);
    const launcherMode = (programs.launcher?.size ?? 0) > 0;
    const lp = l.parent !== null && programs.launcher?.has(l.parent.programId) ? l.parent : null;
    const viaLauncher = lp !== null && lp.data[0] === LAUNCHER_LAUNCH_MARKET && lp.accounts.length >= 9 && lp.accounts[5] === market;
    if (launcherMode && lp !== null && !viaLauncher) return void c.unresolved(l, name, "Core CreateMarket under a Launcher instruction that is not a well-formed LaunchMarket (Op 1, market = account 5)");
    const creator = viaLauncher ? lp!.accounts[2] : tx.feePayer;
    if (!creator) return void c.unresolved(l, name, "no fee payer to name as deployer");
    const listed = !launcherMode || viaLauncher;
    const number = readRwMarket(c.snap(market).post)?.marketId ?? c.coreWords(l)?.[1];
    const marketId = number !== undefined ? number.toString() : null;
    const keyOpt = (off: number): string | null => (d.subarray(off, off + 32).some((x) => x !== 0) ? keyAt(d, off) : null);
    if (listed) out.markets.push({
      marketId,
      row: {
        slab_address: market,
        mint_address: mint, // the collateral mint; identity comes from the oracle feed
        symbol: "UNKNOWN",
        name: "Unknown Token",
        decimals: 6,
        deployer: creator,
        oracle_authority: oracleAuth,
        initial_price_e6: null, // a new market has no price until its oracle gives one
        max_leverage: imBps > 0n ? Math.max(1, Math.floor(10_000 / Number(imBps))) : 1,
        trading_fee_bps: Number(tradeFeeBps),
        lp_collateral: null,
        matcher_context: null,
        status: viaLauncher ? "unverified" : "active",
        logo_url: null,
      },
    });
    c.event(l, "market_created", {
      slab_address: market,
      actor: creator,
      subject: dex,
      detail: {
        listed, via: viaLauncher ? "Launcher" : launcherMode ? "core_direct" : "core", launcher_record: viaLauncher ? lp!.accounts[1] : null, fee_payer: tx.feePayer,
        market_id: marketId, mint, oracle_auth: oracleAuth,
        im_bps: imBps.toString(), mm_bps: u64(d, 9).toString(), liq_fee_bps: u64(d, 17).toString(), trade_fee_bps: tradeFeeBps.toString(), max_move_bps: u64(d, 33).toString(),
        max_oi: u64(d, 41).toString(), max_staleness: u64(d, 49).toString(), min_mm: u64(d, 57).toString(), funding_cfg: u64(d, 65).toString(), max_front_bps: u64(d, 73).toString(),
        reward_recipient: keyOpt(81), insurance_auth: keyOpt(113), buffer_auth: keyOpt(145), rent_to: keyOpt(177),
      },
    });
  }

  return (l: Loc): boolean => {
    const a = l.ix.accounts;
    switch (l.ix.data[0]) {
      case RW_CORE_OP.InitDex: // data [0, allowFreeze]
        if (c.shape(l, "InitDex", 2, 6)) c.event(l, "dex_init", { subject: a[0], actor: a[1], detail: { mint: a[2], vault: a[3], allow_freeze: l.ix.data[1] } });
        return true;
      case RW_CORE_OP.CreateMarket: createMarket(l); return true;
      case RW_CORE_OP.Trade: trade(l); return true;
      case RW_CORE_OP.TradeWithMatcher: tradeWithMatcher(l); return true;
      case RW_CORE_OP.Liquidate: liquidate(l); return true;
      case RW_CORE_OP.Takeover: takeover(l); return true;
      case RW_CORE_OP.StartWindDown: {
        const last = c.coreWords(l)?.[1];
        if (c.shape(l, "StartWindDown", 1, 1)) c.event(l, "market_winddown", { slab_address: a[0], actor: tx.feePayer, detail: { permissionless: true, ...(last !== undefined ? { last_oracle_slot: last.toString() } : {}) } });
        return true;
      }
      case RW_CORE_OP.ResolveMarket: {
        const gains = c.coreWords(l)?.[1];
        if (c.shape(l, "ResolveMarket", 1, 1)) c.event(l, "market_resolved", { slab_address: a[0], detail: { dex: programs.dex ?? null, ...(gains !== undefined ? { gains: gains.toString() } : {}) } });
        return true;
      }
      case RW_CORE_OP.CloseAccount: // portfolios only; markets are Op 26
        if (c.shape(l, "CloseAccount", 1, 2)) c.event(l, "account_close", { subject: a[0], actor: a[1], detail: { account_kind: "portfolio", destination: a[1], owner: a[1] } });
        return true;
      case RW_CORE_OP.CloseMarket:
        if (c.shape(l, "CloseMarket", 1, 2)) c.event(l, "account_close", { slab_address: a[0], subject: a[0], actor: tx.feePayer, detail: { account_kind: "market", destination: a[1], owner: null } });
        return true;
      case RW_CORE_OP.SetPortfolioMatcher: // the System program (all-zero key) is nobody
        if (c.shape(l, "SetPortfolioMatcher", 1, 3)) c.event(l, "matcher_bound", { subject: a[0], actor: a[1], detail: { matcher_ctx: a[2], unbind: a[2] === SYSTEM_PROGRAM } });
        return true;
      default:
        return false;
    }
  };
}
