/**
 * What the history of one wallet adds up to. A figure is given only when it is exactly what Core's rules give for the recorded transactions;
 * in any doubt it is `null` with a short reason. Display only: margins, order limits and signatures read the chain. rewrite-v1 only.
 *
 *   GET /lean/positions?trader=           one entry per open position (per PORTFOLIO and market: an owner may have several portfolios), average entry price, `proof`
 *   GET /lean/fills?trader=[&market=]     the wallet's fills, newest first: realised profit, fee and funding, or `null` and why
 *
 * The fold runs per portfolio and market, one slot at a time (the order of transactions inside a slot is not recorded).
 *   - nothing here says what the chain holds NOW. `source: "stored-read"` + `readSlot` + `readAgeMs`: the portfolio, as the indexer read it at that slot, held this size.
 *     `source: "fills"`: no such read. Whoever shows an entry price compares size and side with a chain read of its own first (README).
 *   - realised profit: GROSS, from the fills alone: (price - exact average entry) x closed contracts, in quote atoms, rounded down once (a loss away from zero, as
 *     Core's shareUp / shareDown do). Core has no such number: it settles the whole position at every price move, rounds each time and adds funding.
 *   - what ends the proof, from its slot on: a liquidation that may have cut a side (units are then not contracts), a fill the decoder could not read, a fill where
 *     this portfolio was the seller or the maker (it has no row of its own), a takeover BY this portfolio, a RiskController split or drain.
 *   - a market that is not active: Core's Op 13 closes anybody's position there and names no dex, so it is never listed. What came after the last slot in which the market was
 *     READ as active is not known (`MarketData.activity`).
 *   - a market ADDRESS that held two markets (closed, then created again with the same key): nothing there is given, not even the fee rate (`lifeOf`).
 *   - fills through a matcher and liquidations that older code recorded (`exact_after_slot`): their price or size may not be the chain's.
 *   - what leaves nothing proven: a transaction that was given up on, a history still being read, more fills than are folded at once, a fill without a slot.
 *   - the taker's fee: Core charges `tradeFeeBps` at the MARK on the contracts a trader opens or takes over; closing is free (TradeMoney.lean `charged`). Computed from that rule;
 *     the measured fee, when there is one, has to fit it.
 */
import type { LocalLeanStore } from "./local-store.js";
import type { MarketData } from "./marketData.js";
import { SIDE, readRwPortfolio } from "./layout.js";

const E6 = 1_000_000n;
/** fills folded at once, and portfolios of one wallet looked at: the bound on the work of one request */
export const MAX_FOLD = 2000, MAX_PORTFOLIOS = 50;
/** a longer denominator of the exact average is given up on, so that a crafted sequence of partial closes cannot make the arithmetic slow */
const MAX_DEN = 1n << 512n;
const LIQ_LEG_BASE = 1000, WIND_DOWN_LEG_BASE = 100_000, FILL_INNER_BASE = 1_000_000;
const abs = (x: bigint) => (x < 0n ? -x : x);
const gcd = (a: bigint, b: bigint): bigint => { while (b) [a, b] = [b, a % b]; return a; };
/** rounded towards minus infinity: a gain down, a loss up (d > 0) */
const floorDiv = (n: bigint, d: bigint): bigint => (n < 0n && n % d !== 0n ? n / d - 1n : n / d);

export interface FoldRow {
  market: string;
  /** trade: the direction of the fill. Liquidation: the side of the position that was closed (as the decoder writes it). Wind-down close: the direction of the closing trade. */
  side: "long" | "short" | null;
  size: string | null; price: number | null; liquidation: boolean; kind: string; sig: string; ordinal: number; slot: number | null; at: string | null;
  portfolio?: string | null; feeAtoms?: string | null; markE6?: string | null; /** the fill went through a RiskController */ rc?: boolean; /** recorded by older rules, which may have got its price or size wrong */ old?: boolean;
}
export interface FillOut {
  sig: string; ordinal: number; portfolio: string | null; market: string; side: string | null; size: string | null; priceE6: string | null;
  /** why there is no price (or no size); null when there is one */
  priceReason: string | null; slot: number | null; at: string | null; liquidation: boolean;
  realizedPnlAtoms: string | null;
  /** true: the exact figure is not a whole number of atoms and was rounded down (a loss up) */
  realizedRounded: boolean | null;
  realizedReason: string | null;
  feeAtoms: string | null; feeTakerAtoms: string | null; feeReason: string | null;
  fundingAtoms: null; fundingReason: string;
  /** the slot of the stored portfolio read that agreed with the fills of this portfolio and market; null = they were not checked against any */
  readSlot: number | null;
}
export interface PositionOut {
  portfolio: string; market: string; side: "long" | "short" | null; size: string | null;
  /** the average entry, rounded down when `entryRounded`; `entryExact` is the exact fraction (E6 price) */
  entryPriceE6: string | null; entryRounded: boolean | null; entryExact: { num: string; den: string } | null;
  fills: number | null; openedAt: string | null; lastFillSlot: number | null;
  /** "fold-only": the entry is exact for the recorded fills. "unknown": no entry, see `reason` */
  proof: "fold-only" | "unknown"; reason: string | null;
  /** where `size` and `side` come from: a portfolio read the indexer stored (at `readSlot`, `readAgeMs` before this answer was built), the fills alone, or nowhere */
  source: "stored-read" | "fills" | null; readSlot: number | null; readAgeMs: number | null;
}
export const FUNDING_REASON = "funding is settled inside the portfolio and is not carried by the transaction history";
export const REALIZED_BASIS = "gross-from-fills: (price - average entry) x closed size; excludes fees, funding and the rounding of Core's settlements";
const WHY = {
  cut: "more fills than the indexer folds at once",
  order: "fills of different transactions in one slot: their order is not known, and it changes the result",
  slot: "a fill whose slot is not known",
  adl: "a liquidation in this market may have cut the position (ADL): its size in contracts is not in the history",
  unresolved: "a transaction that moved, or may have moved, this position could not be read",
  other: "this portfolio was the seller or the maker of a fill, which is not folded",
  takeover: "this portfolio took over a position, at a mark the history does not carry exactly",
  rc: "a RiskController split or drain moved this position without a fill",
  chain: "the fills do not add up to the stored read of the portfolio (something moved it that the indexer has not read)",
  windDown: "the market is winding down or ended: anybody can clear a position there, in a transaction the indexer does not see",
  notRead: "the market has not been read since the last fill: whether it was still active is not known yet",
  unreadMarket: "the market has not been read: whether it is active is not known",
  reused: "this address held more than one market: which of them the history is about is not known",
  old: "recorded by an older version of the indexer, which did not show that the price and the size are the chain's",
  mark: "a liquidation or takeover is at the mark of its moment, which the transaction does not carry",
  noPrice: "a close at wind-down carries no price",
  orphan: "a fill and its event do not belong together: the portfolio is not known",
};

const px = (r: FoldRow): bigint | null => (r.price !== null && r.price > 0 ? BigInt(Math.round(r.price * 1e6)) : null);
const contracts = (r: FoldRow): bigint | null => (r.side === null || r.size === null || !/^[1-9]\d*$/.test(r.size) ? null : BigInt(r.size));
/** what the row adds to the position; a liquidation row carries the side it closed */
const delta = (r: FoldRow, q: bigint): bigint => ((r.side === "long") !== r.liquidation ? q : -q);
const closeOnly = (r: FoldRow) => r.liquidation || r.kind !== "trade";

/** something that ends the proof from `slot` on */
export interface Taint { slot: number; reason: string }
export interface RowResult { real: bigint | null; rounded: boolean; /** contracts of the fill that closed the position; null = not known */ closed: bigint | null; reason: string | null }
export interface MarketFold {
  pos: bigint;
  /** price x contracts of the open position is exactly cost / costDen (E6) */
  cost: bigint; costDen: bigint;
  fills: number; openedAt: string | null; lastSlot: number | null;
  /** the average is not known until the position is flat or turns round */
  unsure: string | null;
  /** there was such a doubt at some time */
  everUnsure: string | null;
  /** nothing after this is known */
  broken: string | null;
  realized: Map<FoldRow, bigint | null>; results: Map<FoldRow, RowResult>;
}

/** the rows of ONE portfolio in ONE market, oldest first */
export function foldOne(rows: readonly FoldRow[], taint: Taint | null = null): MarketFold {
  const m: MarketFold = { pos: 0n, cost: 0n, costDen: 1n, fills: 0, openedAt: null, lastSlot: null, unsure: null, everUnsure: null, broken: null, realized: new Map(), results: new Map() };
  const put = (r: FoldRow, x: Partial<RowResult>) => { const v = { real: null, rounded: false, closed: null, reason: null, ...x }; m.results.set(r, v); m.realized.set(r, v.real); };
  const doubt = (why: string) => { m.unsure = why; m.everUnsure = why; };
  const flat = () => { m.pos = 0n; m.cost = 0n; m.costDen = 1n; m.openedAt = null; m.unsure = null; };
  /** the average stays, `q` of the contracts go */
  const reduce = (q: bigint) => {
    const held = abs(m.pos), rest = held - q;
    m.pos = m.pos > 0n ? rest : -rest;
    if (rest === 0n) return flat();
    m.cost *= rest;
    if (m.cost % held === 0n) { m.cost /= held; return; }
    m.costDen *= held;
    if (m.costDen > MAX_DEN) { const g = gcd(m.cost, m.costDen); m.cost /= g; m.costDen /= g; if (m.costDen > MAX_DEN) doubt("the exact average entry has too many digits"); }
  };
  const apply = (r: FoldRow) => {
    if (r.kind === "settlement") { if (m.pos !== 0n) m.fills++; flat(); return put(r, { reason: "a leg cleared at resolution" }); }
    const q = contracts(r)!, d = delta(r, q), held = abs(m.pos), adds = m.pos === 0n || (m.pos > 0n) === (d > 0n);
    if (closeOnly(r)) {
      if (adds || q > held) { m.broken = "a liquidation or close that the fills before it do not explain"; return put(r, { reason: m.broken }); }
      m.fills++; reduce(q);
      return put(r, { closed: q, reason: r.liquidation ? "a liquidation or takeover closes at a mark the history does not carry exactly, with a fee that is not in it" : "a close at wind-down carries no price" });
    }
    const p = px(r)!;
    m.fills++;
    if (adds) {
      if (m.pos === 0n) m.openedAt = r.at;
      m.pos += d; m.cost += q * p * m.costDen;
      return put(r, m.unsure ? { closed: 0n, reason: m.unsure } : { real: 0n, closed: 0n });
    }
    const closed = q < held ? q : held, num = (closed * p * m.costDen * held - m.cost * closed) * (m.pos > 0n ? 1n : -1n), den = m.costDen * held * E6;
    put(r, m.unsure ? { closed, reason: m.unsure } : { real: floorDiv(num, den), rounded: num % den !== 0n, closed });
    reduce(closed);
    if (q > held) { m.pos = d > 0n ? q - held : held - q; m.cost = (q - held) * p; m.openedAt = r.at; } // turned round: the rest opens at this price, whatever was not known before
  };
  if (rows.some((r) => !r.slot)) m.broken = WHY.slot;
  for (let i = 0, j = 0; i < rows.length; i = j) {
    const slot = rows[i].slot;
    while (j < rows.length && rows[j].slot === slot) j++;
    const g = rows.slice(i, j), moves = g.filter((r) => r.kind !== "settlement");
    if (!m.broken && taint && slot! >= taint.slot) m.broken = taint.reason;
    if (!m.broken && moves.some((r) => contracts(r) === null)) m.broken = "a fill without a usable side or size";
    if (!m.broken && moves.some((r) => !closeOnly(r) && px(r) === null)) m.broken = "a fill without a price";
    if (m.broken) { for (const r of g) put(r, { reason: m.broken }); continue; }
    m.lastSlot = slot;
    const inOrder = g.length === 1 || !moves.length || (g.every((r) => r.sig === g[0].sig) && !g.some(closeOnly));
    if (!inOrder) {
      // the order does not matter when every fill adds, or when every fill reduces and none can close more than is there
      const ds = moves.map((r) => delta(r, contracts(r)!)), up = ds[0] > 0n, sum = ds.reduce((a, b) => a + b, 0n);
      const free = moves.length === g.length && ds.every((d) => d > 0n === up) && (m.pos === 0n || m.pos > 0n === up || abs(sum) <= abs(m.pos));
      if (!free) {
        for (const r of g) put(r, { reason: WHY.order });
        doubt(WHY.order);
        if (g.some(closeOnly)) { m.broken = WHY.order; continue; }
        if (m.pos === 0n) m.openedAt = g[0].at;
        m.fills += g.length; m.pos += sum; m.cost = 0n; m.costDen = 1n; // the size is known all the same
        if (m.pos === 0n) flat();
        continue;
      }
    }
    for (const r of g) { if (m.broken) put(r, { reason: m.broken }); else apply(r); }
  }
  if (!m.broken && taint) m.broken = taint.reason;
  return m;
}

/** several markets (and portfolios) at once, keyed by market, or by `portfolio|market` for rows that name their portfolio */
export function foldFills(rows: readonly FoldRow[]): Map<string, MarketFold> {
  const by = new Map<string, FoldRow[]>();
  for (const r of rows) { const k = r.portfolio ? `${r.portfolio}|${r.market}` : r.market, l = by.get(k); if (l) l.push(r); else by.set(k, [r]); }
  return new Map([...by].map(([k, l]) => [k, foldOne(l)]));
}

/** Core's `shareOfValue`: the fee of one trader for `size` contracts at the mark */
const feeAt = (size: bigint, markE6: bigint, bps: bigint): bigint => ((size * markE6 + E6 - 1n) / E6 * bps + 9_999n) / 10_000n;

export interface Status { slot?: number; complete: boolean }
export interface Positions { trader: string; positions: PositionOut[]; throughSlot: number; complete: boolean; reason: string | null; funding: { known: false; reason: string } }
/** `complete`: every fill, liquidation and close of the wallet (among its newest `limit`) is in the list; when false, `reason` says what is missing or may be */
export interface Fills { trader: string; fills: FillOut[]; complete: boolean; reason: string | null; realizedBasis: string }

/** why the recorded history as a whole may lack a fill. A transaction that was given up on stays missing for good (IndexerView.complete forgets it after a day: that is enough for 24 h volumes only). */
function gapOf(store: LocalLeanStore, status: Status): string | null {
  if (store.skipped() > 0) return "a transaction could not be read and was given up on: a fill may be missing";
  return status.complete ? null : "the indexer is still catching up: fills may be missing";
}

/** the newest rows of the wallet (at most `limit`), oldest first; `cut` = there are more */
export function loadFills(store: LocalLeanStore, trader: string, market?: string, limit = MAX_FOLD): { rows: FoldRow[]; cut: boolean } {
  const rows = store.db.prepare(`SELECT t.slab_address market, t.side side, t.size size, t.price price, t.is_liquidation liq, COALESCE(t.kind,'trade') kind, t.tx_signature sig, t.leg_index ord, t.created_at at, (SELECT slot FROM seen s WHERE s.signature=t.tx_signature) slot
    FROM trades t WHERE t.trader=?${market ? " AND t.slab_address=?" : ""} ORDER BY t.created_at DESC, t.tx_signature DESC, t.leg_index DESC LIMIT ?`).all(...(market ? [trader, market] : [trader]), limit + 1) as { market: string; side: string | null; size: string | null; price: number | null; liq: number; kind: string; sig: string; ord: number; slot: number | null; at: string | null }[];
  const list = rows.slice(0, limit).map((r) => ({ market: r.market, side: r.side === "long" || r.side === "short" ? r.side : null, size: r.size, price: r.price, liquidation: !!r.liq, kind: r.kind, sig: r.sig, ordinal: r.ord, slot: r.slot, at: r.at }) as FoldRow);
  // a row whose slot is not known yet is the newest there is
  const at = (r: FoldRow) => r.slot || Number.MAX_SAFE_INTEGER;
  list.sort((a, b) => at(a) - at(b) || (a.at ?? "").localeCompare(b.at ?? "") || a.sig.localeCompare(b.sig) || a.ordinal - b.ordinal);
  return { rows: list, cut: rows.length > limit };
}

/** the portfolio, the measured fee and the mark of each row, from the event the decoder wrote with it (none, or not exactly one: the portfolio stays unknown) */
function attach(store: LocalLeanStore, rows: readonly FoldRow[]): void {
  const oldTo = store.exactAfter(), old = (r: FoldRow) => (r.slot || 0) <= oldTo;
  type Ev = { sig: string; market: string; kind: string; ix: number; n: number; subject: string | null; row: string };
  const by = new Map<string, Ev[]>(); // one read for all rows: a query per row cost four times as much
  for (const e of store.db.prepare("SELECT signature sig, slab_address market, kind, ix_index ix, inner_index n, subject, row FROM lean_events WHERE signature IN (SELECT value FROM json_each(?)) AND kind IN ('fill','liquidation','dead_leg_cleared')").all(JSON.stringify([...new Set(rows.map((r) => r.sig))])) as Ev[]) {
    const k = `${e.sig}|${e.market}`, l = by.get(k); if (l) l.push(e); else by.set(k, [e]);
  }
  for (const r of rows) {
    if (r.liquidation && old(r)) r.old = true;
    const e = (by.get(`${r.sig}|${r.market}`) ?? []).map((x) => ({ ...x, d: (JSON.parse(x.row).detail ?? {}) as { fill_ordinal?: number; fee_atoms?: string | null; mark_price_e6?: string; at_mark?: boolean; via?: string; matcher_ctx?: string } })).filter((x) =>
      r.liquidation ? x.kind === "liquidation" && LIQ_LEG_BASE + x.ix * 100 + x.n - FILL_INNER_BASE === r.ordinal
      : r.kind === "trade" ? x.kind === "fill" && x.d.fill_ordinal === r.ordinal
      : x.kind === "dead_leg_cleared" && WIND_DOWN_LEG_BASE + x.ix === r.ordinal);
    if (e.length !== 1) continue;
    r.portfolio = e[0].subject;
    if (r.kind !== "trade" || r.liquidation) continue;
    const { d } = e[0];
    r.feeAtoms = d.fee_atoms ?? null; r.rc = d.via === "RiskController"; if (d.matcher_ctx && old(r)) r.old = true;
    r.markE6 = d.mark_price_e6 ?? (d.at_mark ? px(r)?.toString() ?? null : null);
  }
}

/**
 * What is known of the market(s) at an address. Core closes an empty market (Op 26) and lets the holder of the key create another one there (Op 2), so an address is one market only when it was created
 * once and every read of it showed that one: Core's number of a market is never given twice in a dex. `born`: nobody held a position there before that slot (0 = not known).
 */
function lifeOf(store: LocalLeanStore, data: MarketData | null, m: string): { reused: boolean; born: number } {
  const made = store.db.prepare("SELECT slot, subject dex, json_extract(row,'$.detail.market_id') id FROM lean_events WHERE kind='market_created' AND slab_address=? LIMIT 2").all(m) as { slot: number; dex: string | null; id: string | null }[], now = data?.identity(m);
  const other = made.length === 1 && !!now && ((made[0].id !== null && now.id !== undefined && String(made[0].id) !== now.id) || (made[0].dex !== null && now.dex !== undefined && made[0].dex !== now.dex));
  return { reused: made.length > 1 || !!now?.reused || other, born: made.length === 1 ? made[0].slot : 0 };
}

/** one portfolio in one market: its rows, and what else touched it */
interface Book {
  portfolio: string; rows: FoldRow[]; taint: Taint | null;
  /** the last slot in which something is known to have moved it (a chain read must not be older) */
  last: number;
  /** its units may not be contracts any more */
  cutSide: boolean;
  /** the leg was cleared, and nothing touched it after that */
  gone: boolean;
  /** `active`: read as active at or after the last known move */
  market: string; activeSlot: number; state: "active" | "winding-down" | "ended" | "unread"; reused: boolean;
  /** something of this portfolio's here is not, or may not be, in the wallet's list of fills */
  missing: string | null;
}
const least = (...xs: (number | null)[]): number | null => xs.reduce((a, x) => (x === null ? a : a === null ? x : Math.min(a, x)), null);

/**
 * Every (portfolio, market) that the recorded history touches, for these portfolios, and the `legs` a stored read holds (perhaps without any history); `only` = one market.
 * Every lookup is an index seek or a covering read of this portfolio's own rows, so the answer does not get slower with what other wallets do.
 * `data` null: the caller holds no market reads (tools, tests of the fold); the service always passes them, and then a market that was not read proves nothing.
 */
function booksOf(store: LocalLeanStore, data: MarketData | null, rows: readonly FoldRow[], portfolios: Iterable<string>, whole: boolean, legs: readonly (readonly [string, string])[] = [], only?: string): Map<string, Book> {
  const { db } = store, books = new Map<string, Book>(), cleared = new Map<Book, number>(), moved = new Map<Book, number>();
  const book = (portfolio: string, market: string) => { const k = `${portfolio}|${market}`; let b = books.get(k); if (!b) books.set(k, (b = { portfolio, market, rows: [], taint: null, last: -1, cutSide: false, gone: false, activeSlot: -1, state: "active", reused: false, missing: null })); return b; };
  const taint = (b: Book, slot: number, reason: string) => { if (!b.taint || slot < b.taint.slot) b.taint = { slot, reason }; };
  const move = (b: Book, slot: number) => { b.last = Math.max(b.last, slot); moved.set(b, Math.max(moved.get(b) ?? -1, slot)); };
  for (const r of rows) if (r.portfolio) { const b = book(r.portfolio, r.market); b.rows.push(r); if (r.kind === "trade") move(b, r.slot ?? Number.MAX_SAFE_INTEGER); else b.last = Math.max(b.last, r.slot ?? 0); }
  type Span = { m: string | null; lo: number; hi: number };
  const at = only ? "=?" : "IS NOT ?", mk = only ?? null; // one market, or every row that names one
  // INDEXED BY: when one portfolio is most of the table (a maker) the planner would rather read it all
  // the other side of a fill has no row of its own (decodeRewrite.ts: one row per fill, the buyer's or the taker's)
  const seller = db.prepare(`SELECT slab_address m, MIN(slot) lo, MAX(slot) hi FROM lean_events INDEXED BY ev_short_pfl WHERE kind='fill' AND json_extract(row,'$.detail.short_portfolio')=? AND subject IS NOT ? AND slab_address ${at} GROUP BY slab_address`);
  const maker = db.prepare(`SELECT slab_address m, MIN(slot) lo, MAX(slot) hi FROM lean_events INDEXED BY ev_lp_pfl WHERE kind IN ('fill','rc_split','rc_drain') AND json_extract(row,'$.detail.lp_portfolio')=? AND slab_address ${at} GROUP BY slab_address`);
  const taker = db.prepare(`SELECT slab_address m, MIN(slot) lo, MAX(slot) hi FROM lean_events INDEXED BY ev_takeover_pfl WHERE kind='liquidation' AND json_extract(row,'$.detail.takeover_portfolio')=? AND slab_address ${at} GROUP BY slab_address`);
  const own = db.prepare(`SELECT kind k, slab_address m, slot s, signature sig, block_time at FROM lean_events INDEXED BY ev_leg_moves WHERE subject=? AND kind IN ('dead_leg_cleared','resolved_claim','rc_split','rc_drain') AND slab_address ${at}`);
  const count = db.prepare(`SELECT slab_address m, COUNT(*) c FROM lean_events INDEXED BY ev_fill_subject WHERE subject=? AND kind='fill' AND slab_address ${at} GROUP BY slab_address`);
  const cut = db.prepare("SELECT MIN(slot) lo FROM lean_events INDEXED BY ev_cut WHERE kind='liquidation' AND json_extract(row,'$.detail.mode') IS NOT 'takeover' AND slab_address=?");
  // the same rule as LocalLeanStore.positionContext().netPosition, except a clear: its own event says the leg is gone. A marker without a market counts for every market.
  // Such a marker cannot be about a market that did not exist yet.
  const span = (index: string, where: string) => { const q = (f: string) => `(SELECT ${f}(slot) FROM lean_events INDEXED BY ${index} WHERE kind='unresolved_fill' AND ${where} AND slab_address IS ?1 AND slot>=?2)`; return db.prepare(`SELECT ${q("MIN")} lo, ${q("MAX")} hi`); };
  const unreadLiq = span("ev_unread_liq", "substr(json_extract(row,'$.detail.op'),1,9)='Liquidate'"), unreadAnon = span("ev_unread_anon", "json_extract(row,'$.detail.portfolios[0]') IS NULL");
  const named = [0, 1].map((i) => db.prepare(`SELECT slab_address m, MIN(slot) lo, MAX(slot) hi FROM lean_events INDEXED BY ev_unread_p${i} WHERE kind='unresolved_fill' AND json_extract(row,'$.detail.portfolios[${i}]')=? AND json_extract(row,'$.detail.op') IS NOT 'ClearDeadLeg' GROUP BY slab_address`));
  const once = new Map<string, unknown>(), of = <T>(k: string, f: () => T): T => { if (!once.has(k)) once.set(k, f()); return once.get(k) as T; };
  const reads = new Map<string, Span[]>();
  for (const p of portfolios) {
    for (const [q, args, why] of [[seller, [p, p, mk], WHY.other], [maker, [p, mk], WHY.other], [taker, [p, mk], WHY.takeover]] as const) for (const x of q.all(...args) as Span[]) if (x.m) { const b = book(p, x.m); taint(b, x.lo, why); move(b, x.hi); b.missing ??= why === WHY.takeover ? "a takeover by this wallet is not listed" : "fills in which this wallet was the seller or the maker are not listed"; }
    for (const e of own.all(p, mk) as { k: string; m: string; s: number; sig: string; at: string | null }[]) {
      const b = book(p, e.m);
      if (e.k.startsWith("rc_")) { taint(b, e.s, WHY.rc); move(b, e.s); b.missing ??= "a RiskController split or drain is not listed"; continue; }
      b.last = Math.max(b.last, e.s); cleared.set(b, Math.max(cleared.get(b) ?? -1, e.s));
      if (!b.rows.some((r) => r.sig === e.sig && r.kind !== "trade")) { b.rows.push({ market: e.m, side: null, size: null, price: null, liquidation: false, kind: "settlement", sig: e.sig, ordinal: 0, slot: e.s, at: e.at, portfolio: p }); if (e.k === "dead_leg_cleared") b.missing ??= "a cleared position is not listed"; }
    }
    if (whole) for (const x of count.all(p, mk) as { m: string; c: number }[]) if (x.m) { const b = book(p, x.m); if (x.c !== b.rows.filter((r) => r.kind === "trade" && !r.liquidation).length) { taint(b, 0, WHY.orphan); b.missing ??= WHY.orphan; } }
    const u = named.flatMap((q) => q.all(p) as Span[]);
    if (u.length) reads.set(p, u);
    for (const x of u) if (x.m && (!only || x.m === only)) book(p, x.m);
  }
  for (const [p, m] of legs) if (!only || m === only) book(p, m);
  const orphans = new Set(rows.filter((r) => !r.portfolio).map((r) => r.market));
  for (const b of books.values()) {
    const m = b.market;
    if (orphans.has(m)) taint(b, 0, WHY.orphan);
    const life = of(`life|${m}`, () => lifeOf(store, data, m));
    if (life.reused) { b.reused = true; b.missing ??= WHY.reused; }
    for (const r of b.rows) if (r.old) { taint(b, r.slot ?? 0, WHY.old); b.missing ??= WHY.old; }
    const adl = of(`cut|${m}`, () => (cut.get(m) as { lo: number | null }).lo);
    if (adl !== null) { taint(b, adl, WHY.adl); b.cutSide = true; }
    const liq = of(`liq|${m}`, () => [unreadLiq.get(m, 0), unreadLiq.get(null, life.born)] as { lo: number | null; hi: number | null }[]), anon = of(`anon|${m}`, () => [unreadAnon.get(m, 0), unreadAnon.get(null, life.born)] as { lo: number | null; hi: number | null }[]);
    const mine = (reads.get(b.portfolio) ?? []).filter((x) => x.m === null || x.m === m), all = [...liq, ...anon, ...mine], lo = least(...all.map((x) => x.lo));
    if (lo !== null) { taint(b, lo, WHY.unresolved); move(b, Math.max(...all.map((x) => x.hi ?? -1))); if (liq.some((x) => x.lo !== null)) b.cutSide = true; }
    if (mine.length || anon.some((x) => x.lo !== null)) b.missing ??= WHY.unresolved;
    b.gone = cleared.has(b) && cleared.get(b)! > (moved.get(b) ?? -1);
    if (data) {
      const a = of(`act|${m}`, () => data.activity(m)); b.state = a.state; b.activeSlot = a.activeSlot;
      if (a.state !== "active" || a.activeSlot < b.last) taint(b, a.activeSlot + 1, a.state === "active" ? WHY.notRead : a.state === "unread" ? WHY.unreadMarket : WHY.windDown);
    }
    if (b.reused) b.taint = { slot: 0, reason: WHY.reused };
    b.rows.sort((x, y) => (x.slot || Number.MAX_SAFE_INTEGER) - (y.slot || Number.MAX_SAFE_INTEGER)); // stable: the order of loadFills inside a slot
  }
  return books;
}
/** the market stopped being active when this position was already flat, and nothing moved it after: no clear can have touched it (a position is needed for one) */
const flatBefore = (b: Book, f: MarketFold): boolean => b.state !== "active" && f.broken === WHY.windDown && f.pos === 0n && !f.unsure && b.last <= b.activeSlot;

/** the portfolios the history names as this wallet's */
function portfoliosOf(store: LocalLeanStore, trader: string): string[] {
  return (store.db.prepare(`SELECT subject p FROM lean_events INDEXED BY ev_open_owner WHERE kind='portfolio_open' AND actor=?1 UNION SELECT json_extract(row,'$.detail.short_portfolio') p FROM lean_events INDEXED BY ev_short_owner WHERE kind='fill' AND json_extract(row,'$.detail.short_owner')=?1
    UNION SELECT json_extract(row,'$.detail.takeover_portfolio') p FROM lean_events INDEXED BY ev_takeover_owner WHERE kind='liquidation' AND json_extract(row,'$.detail.takeover_owner')=?1 LIMIT ${MAX_PORTFOLIOS + 1}`).all(trader) as { p: string | null }[]).map((r) => r.p).filter((p): p is string => !!p);
}

/** the read of the portfolio the indexer holds, when it is this wallet's: signed units by market */
function chainView(data: MarketData | null, portfolio: string, trader: string): { slot: number; ageMs: number | null; legs: Map<string, bigint> } | null {
  const snap = data?.snapshot(portfolio), p = snap ? readRwPortfolio(snap.data) : null;
  if (!snap || !p || p.owner !== trader) return null;
  return { slot: snap.slot, ageMs: snap.readMs === null ? null : data!.ageOf(snap.readMs), legs: new Map(p.legs.filter((l) => l.side !== SIDE.FLAT && l.rawBasis > 0n).map((l) => [l.market, l.side === SIDE.LONG ? l.rawBasis : -l.rawBasis])) };
}

export function positionsOf(store: LocalLeanStore, data: MarketData | null, trader: string, status: Status): Positions {
  const { rows, cut } = loadFills(store, trader);
  attach(store, rows);
  const portfolios = new Set([...portfoliosOf(store, trader), ...rows.map((r) => r.portfolio).filter((p): p is string => !!p)]);
  const positions: PositionOut[] = [], tooMany = portfolios.size > MAX_PORTFOLIOS ? "more portfolios than the indexer folds at once" : null;
  const missing = gapOf(store, status), gap = missing ?? (cut ? WHY.cut : null) ?? tooMany;
  const out = (): Positions => ({ trader, positions, throughSlot: status.slot ?? 0, complete: gap === null, reason: gap, funding: { known: false, reason: FUNDING_REASON } });
  if (tooMany) return out();
  const chains = new Map([...portfolios].map((p) => [p, chainView(data, p, trader)]));
  const books = booksOf(store, data, rows, portfolios, !cut, [...chains].flatMap(([p, c]) => [...(c?.legs.keys() ?? [])].map((m) => [p, m] as const)));
  for (const b of books.values()) {
    if (b.state === "ended") continue; // Core resolves a market only when no position is left in it (Resolve.lean), and closes only a resolved one
    const c = chains.get(b.portfolio) ?? null, held = c?.legs.get(b.market) ?? 0n, covers = c !== null && c.slot >= b.last;
    const f = foldOne(b.rows, b.taint);
    if (covers ? held === 0n : b.gone || flatBefore(b, f)) continue; // no position: as read, cleared, or flat before anybody could clear it
    // a stored read is no statement about a market in which positions end unseen; units are contracts only while no side was cut, and that needs the whole history
    const read = covers && b.state === "active" && !b.reused, units = !missing && !b.cutSide;
    const from = read ? { source: "stored-read" as const, readSlot: c.slot, readAgeMs: c.ageMs } : { source: null, readSlot: null, readAgeMs: null };
    const bad = gap ?? f.broken ?? f.unsure ?? (covers && held !== f.pos ? WHY.chain : null);
    if (bad) {
      positions.push({ portfolio: b.portfolio, market: b.market, side: read ? (held > 0n ? "long" : "short") : null, size: read && units ? abs(held).toString() : null, entryPriceE6: null, entryRounded: null, entryExact: null, fills: null, openedAt: null, lastFillSlot: f.lastSlot, proof: "unknown", reason: bad, ...from });
      continue;
    }
    if (f.pos === 0n) continue;
    const size = abs(f.pos), den = size * f.costDen, g = gcd(f.cost, den);
    positions.push({ portfolio: b.portfolio, market: b.market, side: f.pos > 0n ? "long" : "short", size: size.toString(), entryPriceE6: (f.cost / den).toString(), entryRounded: f.cost % den !== 0n, entryExact: { num: (f.cost / g).toString(), den: (den / g).toString() },
      fills: f.fills, openedAt: f.openedAt, lastFillSlot: f.lastSlot, proof: "fold-only", reason: read ? null : "the size was not checked against a portfolio read taken after the last fill", ...from, source: read ? "stored-read" : "fills" });
  }
  return out();
}

/** `data`: with it, a stored read that contradicts the fold, or a market not known to be active, takes the proof away here too */
export function fillsOf(store: LocalLeanStore, trader: string, market: string | undefined, limit: number, status: Status, data: MarketData | null = null): Fills {
  const { rows, cut } = loadFills(store, trader, market), shown = rows.slice(-limit), gap = gapOf(store, status) ?? (cut ? WHY.cut : null);
  attach(store, gap ? shown : rows);
  const results = new Map<FoldRow, RowResult>(), checked = new Map<FoldRow, number>();
  let missing = gap;
  if (!gap) {
    const portfolios = new Set([...portfoliosOf(store, trader), ...rows.map((r) => r.portfolio).filter((p): p is string => !!p)]), chains = new Map<string, ReturnType<typeof chainView>>();
    if (portfolios.size > MAX_PORTFOLIOS) missing = "more portfolios than the indexer folds at once";
    else {
      for (const p of portfolios) chains.set(p, chainView(data, p, trader));
      if (rows.some((r) => !r.portfolio)) missing = WHY.orphan;
      for (const b of booksOf(store, data, rows, portfolios, true, [...chains].flatMap(([p, c]) => [...(c?.legs.keys() ?? [])].map((m) => [p, m] as const)), market).values()) {
        const f = foldOne(b.rows, b.taint), c = chains.get(b.portfolio) ?? null, held = c?.legs.get(b.market) ?? 0n, covers = c !== null && c.slot >= b.last;
        const wrong = !f.broken && covers && held !== f.pos;
        for (const [r, x] of f.results) { results.set(r, wrong ? { real: null, rounded: false, closed: null, reason: WHY.chain } : x); if (!wrong && !f.broken && covers) checked.set(r, c.slot); }
        missing ??= b.missing ?? (wrong ? WHY.chain : null) ?? (b.state !== "active" && !flatBefore(b, f) ? (b.state === "unread" ? WHY.unreadMarket : WHY.windDown) : null);
      }
    }
  }
  const lives = new Map<string, boolean>(), reused = (m: string): boolean => { if (!lives.has(m)) lives.set(m, lifeOf(store, data, m).reused); return lives.get(m)!; };
  const bps = new Map<string, bigint | null>(), bpsOf = (m: string): bigint | null => {
    if (!bps.has(m)) { const r = store.db.prepare("SELECT json_extract(row,'$.trading_fee_bps') b FROM markets WHERE slab_address=?").get(m) as { b: number | null } | undefined; bps.set(m, r?.b === null || r?.b === undefined ? null : BigInt(r.b)); }
    return bps.get(m)!;
  };
  /** what Core charged the taker, from its rule, or why that is not known */
  const takerFee = (r: FoldRow, closed: bigint | null): { fee: string | null; why: string | null } => {
    const no = (why: string) => ({ fee: null, why: `the taker's share is not provable: ${why}` });
    if (closeOnly(r)) return { fee: null, why: "the fee of a liquidation or close is not carried by the history" };
    if (reused(r.market)) return no(WHY.reused);
    if (r.rc) return no("a RiskController fill also carries the controller's own fee");
    const q = contracts(r), b = bpsOf(r.market), total = r.feeAtoms === null || r.feeAtoms === undefined ? null : BigInt(r.feeAtoms), rate = r.markE6 && b !== null;
    if (b === 0n && !total) return { fee: "0", why: null };
    if (q === null || closed === null) return total === 0n ? { fee: "0", why: null } : no("how much of the fill closed a position is not known");
    const charged = q - closed;
    if (charged > 0n && !rate) return total === 0n ? { fee: "0", why: null } : no(`the ${b === null ? "fee rate" : "mark"} at the fill is not known${total === null ? " (and the market's fee credit could not be attributed to this fill alone)" : ""}`);
    const fee = charged === 0n ? 0n : feeAt(charged, BigInt(r.markE6!), b!);
    // where the market's fee credit was measured it is a check: the rest is the other side's, never negative, never more than one fee for the whole fill
    if (total !== null && (fee > total || (rate && total - fee > feeAt(q, BigInt(r.markE6!), b!)))) return no("the measured fee does not fit Core's rule");
    return { fee: fee.toString(), why: null };
  };
  const fills = shown.reverse().map((r): FillOut => {
    const x = results.get(r), t = takerFee(r, x?.closed ?? null), real = x?.real ?? null, price = closeOnly(r) || r.old ? null : px(r)?.toString() ?? null;
    return {
      sig: r.sig, ordinal: r.ordinal, portfolio: r.portfolio ?? null, market: r.market, side: r.side, size: r.old ? null : r.size, priceE6: price,
      priceReason: price !== null ? null : r.old ? WHY.old : r.liquidation ? WHY.mark : closeOnly(r) ? WHY.noPrice : "the fill was recorded without a price", slot: r.slot, at: r.at, liquidation: r.liquidation,
      realizedPnlAtoms: real === null ? null : real.toString(), realizedRounded: real === null ? null : x!.rounded, realizedReason: real === null ? gap ?? x?.reason ?? WHY.orphan : null,
      feeAtoms: closeOnly(r) || reused(r.market) ? null : r.feeAtoms ?? null, feeTakerAtoms: t.fee, feeReason: t.why, fundingAtoms: null, fundingReason: FUNDING_REASON, readSlot: checked.get(r) ?? null,
    };
  });
  return { trader, fills, complete: missing === null, reason: missing, realizedBasis: REALIZED_BASIS };
}
