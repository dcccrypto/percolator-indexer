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
import { POSITION_CHANGING_OPS, RW_CORE_OP, RwReqOff, RwReqRow, SIDE, keyAt, readCtxQuotes, readRwMarket, readRwPortfolio, u64 } from "./layout.js";
import { classifyRcFill, type SolLog64Event } from "./events.js";
import type { Loc } from "./decode.js";
import type { AccountSnap, LeanDecoded, LeanEventKind, LeanEventRow, LeanIx, LeanPrograms, LeanTx } from "./types.js";

const E6 = 1_000_000;
const LIQ_LEG_BASE = 1000;
const FILL_INNER_BASE = 1_000_000;
const SYSTEM_PROGRAM = "11111111111111111111111111111111";
const LAUNCHER_LAUNCH_MARKET = 1;
const RC_TRADE_OP = 1;
const SHARED = "another Core instruction of this transaction names the same portfolio: the closed size is not attributable to this call";

export interface RewriteContext {
  tx: LeanTx;
  programs: LeanPrograms;
  locs: readonly Loc[];
  out: LeanDecoded;
  snap: (key: string | undefined) => AccountSnap;
  shape: (l: Loc, name: string, minData: number, minAccounts: number) => boolean;
  unresolved: (l: Loc, op: string, reason: string, rowWritten?: boolean, extra?: Pick<LeanDecoded["unresolved"][number], "scope" | "matcher">) => void;
  event: (l: Loc, kind: LeanEventKind, e: Partial<Pick<LeanEventRow, "slab_address" | "actor" | "subject" | "amount" | "detail">>, innerIndex?: number) => void;
  feeOf: (market: string) => { atoms: bigint | null; why: string | null };
  coreWords: (l: Loc) => bigint[] | null;
  isRc: (ix: LeanIx | null | undefined) => boolean;
  /** the log events of exactly this instruction's frame */
  frameEvents: (l: Loc) => SolLog64Event[];
  blockTime: string | null;
  nextFill: () => number;
  nextLiq: () => number;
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
}

export interface RewriteHandlers {
  /** decodes `l` and answers true, or answers false for the ops decode.ts reads itself */
  handle: (l: Loc) => boolean;
  /** the markets for which something was written about this instruction: a row, a marker, or a proof that nothing moved. decode.ts leaves a marker for every other market it may have moved a position in. */
  told: ReadonlyMap<Loc, ReadonlySet<string>>;
  tell: (l: Loc, market: string) => void;
}
export function rewriteCoreHandlers(c: RewriteContext): RewriteHandlers {
  const { tx, programs, out } = c, told = new Map<Loc, Set<string>>();
  const tell = (l: Loc, market: string) => { const s = told.get(l); if (s) s.add(market); else told.set(l, new Set([market])); };

  const fill = (f: Fill): void => {
    const ordinal = c.nextFill();
    tell(f.l, f.market);
    let fee = c.feeOf(f.market);
    if (fee.atoms === null) {
      // a market without a trade fee needs no measurement
      const m = readRwMarket(c.snap(f.market).pre) ?? readRwMarket(c.snap(f.market).post);
      if (m && m.tradeFeeBps === 0n) fee = { atoms: 0n, why: null };
    }
    out.trades.push({
      slab_address: f.market,
      trader: f.trader,
      side: f.buys ? "long" : "short",
      size: f.qty.toString(),
      price: Number(f.priceE6) / E6,
      fee: fee.atoms === null ? 0 : Number(fee.atoms) / E6,
      tx_signature: tx.signature,
      asset_index: 0,
      leg_index: ordinal,
      is_liquidation: false,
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
  };

  /** the per-market rows of a trade's data, or null when the data and the account list do not fit */
  const orders = (l: Loc, name: string, first: number) => {
    const d = l.ix.data, markets = l.ix.accounts.slice(first);
    if (markets.length < 1 || markets.length > 16 || d.length !== 1 + 18 * markets.length) {
      c.unresolved(l, name, `unexpected shape: ${d.length} data bytes / ${l.ix.accounts.length} accounts`, false, { scope: { slab: null, portfolios: [l.ix.accounts[1], l.ix.accounts[first === 5 ? 2 : 3]].filter((x) => !!x) } });
      return null;
    }
    return markets.map((market, i) => {
      const o = 1 + 18 * i;
      return { market, a: d[o], b: d[o + 1], qty: u64(d, o + 2), price: u64(d, o + 10) };
    });
  };

  function trade(l: Loc): void {
    const a = l.ix.accounts;
    const rows = orders(l, "Trade", 5);
    if (!rows) return;
    const [dex, buyerPfl, sellerPfl, buyer, seller] = a;
    const traded = rows.filter((r) => r.qty > 0n);
    const scope = { slab: traded.length === 1 ? traded[0].market : null, portfolios: [buyerPfl, sellerPfl] };
    if (l.parent && c.isRc(l.parent)) return void riskControllerTrade(l, l.parent, rows, scope);
    if (l.parent && !programs.core.has(l.parent.programId)) {
      return void c.unresolved(l, "Trade", `Core Trade reached by CPI from ${l.parent.programId}: trader not attributable`, false, { scope });
    }
    for (const r of traded) {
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
      fill({ l, op: "Trade", market: r.market, trader: buyer, portfolio: buyerPfl, buys: true, qty: r.qty, priceE6, detail: {
        dex, at_mark: r.price === 0n, long_portfolio: buyerPfl, long_owner: buyer, short_portfolio: sellerPfl, short_owner: seller,
        buyer_only_reduces: r.a !== 0, seller_only_reduces: r.b !== 0,
      } });
    }
  }

  /**
   * RiskController v9 Op 1 Trade -> Core Op 11. RC accounts [rcfg, core, dex, market, lpPortfolio, rcPda, takerPortfolio, takerOwner(S), takerRec, sys, ..others],
   * data [1, takerBuys, pos, flags, 0 x4, qty u64 @8, limitPx u64 @16]. One side of the Core trade is the RC's own portfolio, so the row is the TAKER's.
   */
  function riskControllerTrade(l: Loc, rc: LeanIx, rows: { market: string; qty: bigint; price: bigint }[], scope: { slab: string | null; portfolios: string[] }): void {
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
    fill({ l, op: "Trade", market, trader: takerOwner, portfolio: takerPfl, buys: takerBuys, qty, priceE6, detail: {
      dex, via: "RiskController", rc_program: rc.programId, rc_cfg: rcCfg, taker_buys: takerBuys, taker_portfolio: takerPfl, lp_portfolio: lpPfl, rc_pda: rcPda,
      long_portfolio: buyerPfl, short_portfolio: sellerPfl, reduce_only: (rc.data[3] & 1) === 1, requested_qty: u64(rc.data, 8).toString(), limit_px_e6: u64(rc.data, 16).toString(),
      evt_fill_seen: logged.fill !== null, util_fee_bps: logged.fill ? logged.fill.utilFeeBps.toString() : null,
      evt_gate: gate ? { w_after: gate.wAfter.toString(), n_cap: gate.nCap.toString(), rc_long: gate.rcLong.toString(), rc_short: gate.rcShort.toString() } : null,
      covered_exit: route ? route.fields.coveredExit === 1n : null,
    } });
  }

  function tradeWithMatcher(l: Loc): void {
    const name = "TradeWithMatcher";
    const a = l.ix.accounts;
    const rows = orders(l, name, 7);
    if (!rows) return;
    const [dex, takerPfl, taker, makerPfl, matcherProg, matcherCtx] = a;
    const traded = rows.filter((r) => r.qty > 0n);
    if (traded.length === 0) return;
    const scope = { slab: traded.length === 1 ? traded[0].market : null, portfolios: [takerPfl, makerPfl] };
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
      fill({ l, op: name, market: r.market, trader: taker, portfolio: takerPfl, buys, qty: q.fillQty, priceE6: q.execPrice, detail: {
        dex, taker_is_buying: buys, requested_qty: r.qty.toString(), limit_price_e6: r.price.toString(),
        mark_price_e6: u64(req.data, RwReqOff.rowsBase + RwReqOff.rowStride * j + RwReqRow.mark).toString(),
        matcher_seq: number.toString(), taker_portfolio: takerPfl, lp_portfolio: makerPfl, matcher_program: matcherProg, matcher_ctx: matcherCtx,
      } });
    });
  }

  /** one position (or part of it) gone from `portfolio` by Op 12 / 15, read from the state before and after */
  const closedPosition = (l: Loc, portfolio: string, market: string, detail: Record<string, unknown>, asked: bigint | null = null): "row" | "unchanged" | "unknown" | "shared" => {
    const n = c.nextLiq(); // counted for every market, closed or not: a later decode of the same transaction that knows more gives each market the same key
    // PRE / POST are those of the whole transaction: another Core instruction naming the same portfolio makes the close not this call's alone (audit #576)
    if (c.locs.some((x) => x !== l && programs.core.has(x.ix.programId) && POSITION_CHANGING_OPS.has(x.ix.data[0]) && x.ix.accounts.includes(portfolio))) return "shared";
    const pre = readRwPortfolio(c.snap(portfolio).pre);
    const post = readRwPortfolio(c.snap(portfolio).post);
    const mk = readRwMarket(c.snap(market).post) ?? readRwMarket(c.snap(market).pre);
    if (!pre || !post || !mk || pre.owner !== post.owner) return "unknown"; // another owner: the address was closed and used again (Op 19, then Op 5)
    const before = pre.legs.find((x) => x.market === market && x.side !== SIDE.FLAT);
    if (!before) return "unchanged";
    const after = post.legs.find((x) => x.market === market && x.side !== SIDE.FLAT);
    const closed = before.rawBasis - (after ? after.rawBasis : 0n);
    if (closed <= 0n) return "unchanged";
    // Core: a broke position is closed whole (Portfolio.lean `close`), a takeover never takes more than was asked for (Takeover.lean `taken`). Anything else is not this call's work.
    if (asked === null ? after !== undefined : closed > asked) return "unknown";
    const side = before.side === SIDE.LONG ? "long" : "short";
    out.trades.push({
      slab_address: market,
      trader: pre.owner,
      side,
      size: closed.toString(),
      price: Number(mk.markPrice) / E6,
      fee: 0,
      tx_signature: tx.signature,
      asset_index: 0,
      leg_index: LIQ_LEG_BASE + l.ixIndex * 100 + Math.min(n, 99),
      is_liquidation: true,
      size_provenance: null,
      created_at: c.blockTime ?? undefined,
    });
    c.event(l, "liquidation", {
      slab_address: market,
      actor: pre.owner,
      subject: portfolio,
      amount: closed.toString(),
      detail: { closed_raw: closed.toString(), victim_side: side, mark_price_e6: mk.markPrice.toString(), victim_capital_before: pre.capital.toString(), victim_capital_after: post.capital.toString(), ...detail },
    }, FILL_INNER_BASE + n); // one call may close several markets: the key is the liquidation's ordinal
    return "row";
  };

  function liquidate(l: Loc): void {
    if (!c.shape(l, "Liquidate", 1, 3)) return;
    const [dex, portfolio, ...markets] = l.ix.accounts;
    const results = markets.map((m) => closedPosition(l, portfolio, m, { dex, mode: "broke" }));
    // one call closes every broke position of the portfolio, and each may cut the other side of ITS market: a market whose outcome is not known gets a marker of its own.
    // Core refuses the call when nothing is broke, so "unchanged" everywhere contradicts the chain and proves nothing.
    const none = results.every((r) => r === "unchanged");
    markets.forEach((slab, i) => {
      const r = results[i];
      if (r === "row" || (r === "unchanged" && !none)) return tell(l, slab);
      c.unresolved(l, "Liquidate", r === "shared" ? SHARED : r === "unknown" ? "portfolio before/after or market state not available" : "no position of this portfolio shrank", false, { scope: { slab, portfolios: [portfolio] } });
    });
  }

  function takeover(l: Loc): void {
    const d = l.ix.data;
    const [dex, loser, takerPfl, taker, ...markets] = l.ix.accounts;
    const asked = markets.length >= 1 && d.length === 1 + 8 * markets.length ? markets.map((market, i) => ({ market, qty: u64(d, 1 + 8 * i) })).filter((x) => x.qty > 0n) : [];
    if (asked.length !== 1) return void c.unresolved(l, "Liquidate", `takeover of unexpected shape: ${d.length} data bytes / ${l.ix.accounts.length} accounts`, false, { scope: { slab: null, portfolios: [loser, takerPfl] } });
    const { market, qty } = asked[0];
    const r = closedPosition(l, loser, market, { dex, mode: "takeover", requested_qty: qty.toString(), takeover_portfolio: takerPfl, takeover_owner: taker }, qty);
    // an op name of its own: a takeover hands contracts over and cuts nobody (Takeover.lean, fill at the mark), so an unread one is about these two portfolios only
    if (r === "row") tell(l, market);
    else c.unresolved(l, "Takeover", r === "shared" ? SHARED : r === "unknown" ? "takeover: portfolio before/after or market state not available" : "takeover: the position did not shrink", false, { scope: { slab: market, portfolios: [loser, takerPfl] } });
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

  const handle = (l: Loc): boolean => {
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
  return { handle, told, tell };
}
