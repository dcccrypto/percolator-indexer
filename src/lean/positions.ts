/**
 * What the history of one wallet adds up to. A figure is given only when it is exactly what Core's rules give for the recorded transactions;
 * in any doubt it is `null` with a short reason. Display only: margins, order limits and signatures read the chain. rewrite-v1 only.
 *
 *   GET /lean/positions?trader=           one entry per open position (per PORTFOLIO and market: an owner may have several portfolios), average entry price, `proof`
 *   GET /lean/fills?trader=[&market=]     the wallet's fills, newest first: realised profit, fee and funding, or `null` and why
 *
 * proof.ts decides what is proven (and says how); this file does the arithmetic on it. The fold runs per portfolio and market, one slot at a time (the order of transactions inside a slot is not recorded).
 *   - nothing here says what the chain holds NOW. `exactAt`: the row is exact as of that slot. `source: "stored-read"` + `readSlot` + `readAgeMs`: the portfolio, as the indexer read it at that slot, held this
 *     size. `source: "fills"`: no such read. Whoever shows an entry price compares size and side with a chain read of its own first (README).
 *   - realised profit: GROSS, from the fills alone: (price - exact average entry) x closed contracts, in quote atoms, rounded down once (a loss away from zero, as
 *     Core's shareUp / shareDown do). Core has no such number: it settles the whole position at every price move, rounds each time and adds funding.
 *   - the taker's fee: Core charges `tradeFeeBps` at the MARK on the contracts a trader opens or takes over; closing is free (TradeMoney.lean `charged`). Computed from that rule;
 *     the measured fee, when there is one, has to fit it.
 */
import type { LocalLeanStore } from "./local-store.js";
import type { MarketData } from "./marketData.js";
import { SIDE, readRwPortfolio } from "./layout.js";
import { MAX_PORTFOLIOS, WHY, attach, exactPrice as px, lifeOf, listGap, portfoliosOf, prove, unitsRefused, type FoldRow, type Proof, type Status, type Taint } from "./proof.js";

export { MAX_PORTFOLIOS } from "./proof.js";
export type { FoldRow, Status, Taint } from "./proof.js";

const E6 = 1_000_000n;
/** fills folded at once: the bound on the work of one request */
export const MAX_FOLD = 2000;
/** a longer denominator of the exact average is given up on, so that a crafted sequence of partial closes cannot make the arithmetic slow */
const MAX_DEN = 1n << 512n;
const abs = (x: bigint) => (x < 0n ? -x : x);
const gcd = (a: bigint, b: bigint): bigint => { while (b) [a, b] = [b, a % b]; return a; };
/** rounded towards minus infinity: a gain down, a loss up (d > 0) */
const floorDiv = (n: bigint, d: bigint): bigint => (n < 0n && n % d !== 0n ? n / d - 1n : n / d);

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
  /** what this row says is exact as of this slot: everything the Dex lists up to there was read and the market was active (for a row whose size is not proven, or that the fills do not explain: the slot of the read); null = the row says nothing */
  exactAt: number | null;
}
export const FUNDING_REASON = "funding is settled inside the portfolio and is not carried by the transaction history";
export const REALIZED_BASIS = "gross-from-fills: (price - average entry) x closed size; excludes fees, funding and the rounding of Core's settlements";

const contracts = (r: FoldRow): bigint | null => (r.side === null || r.size === null || !/^[1-9]\d*$/.test(r.size) ? null : BigInt(r.size));
/** what the row adds to the position; a liquidation row carries the side it closed */
const delta = (r: FoldRow, q: bigint): bigint => ((r.side === "long") !== r.liquidation ? q : -q);
const closeOnly = (r: FoldRow) => r.liquidation || r.kind !== "trade";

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

/** `complete`: every position the wallet held at `throughSlot` is in the list, except one that is known to have ended since */
export interface Positions { trader: string; positions: PositionOut[]; throughSlot: number; complete: boolean; reason: string | null; funding: { known: false; reason: string } }
/** `complete`: every fill, liquidation and close of the wallet up to `throughSlot` (among its newest `limit`) is in the list; when false, `reason` says what is missing or may be */
export interface Fills { trader: string; fills: FillOut[]; throughSlot: number; complete: boolean; reason: string | null; realizedBasis: string }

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

/** the market stopped being active when this position was already flat, and nothing moved it after: no clear can have touched it (a position is needed for one) */
const flatBefore = (b: Proof, f: MarketFold): boolean => b.state !== "active" && f.broken === WHY.windDown && f.pos === 0n && !f.unsure && b.last <= b.activeSlot;

/** the read of the portfolio the indexer holds, when it is this wallet's: signed units by market */
function chainView(data: MarketData | null, portfolio: string, trader: string): { slot: number; ageMs: number | null; legs: Map<string, bigint> } | null {
  const snap = data?.snapshot(portfolio), p = snap ? readRwPortfolio(snap.data) : null;
  if (!snap || !p || p.owner !== trader) return null;
  return { slot: snap.slot, ageMs: snap.readMs === null ? null : data!.ageOf(snap.readMs), legs: new Map(p.legs.filter((l) => l.side !== SIDE.FLAT && l.rawBasis > 0n).map((l) => [l.market, l.side === SIDE.LONG ? l.rawBasis : -l.rawBasis])) };
}

/** the wallet: its rows, its portfolios, what the stored reads hold, and the proof of each of its histories with the fold of it */
function walletOf(store: LocalLeanStore, data: MarketData | null, trader: string, status: Status, market?: string) {
  const { rows, cut } = loadFills(store, trader, market);
  attach(store, rows);
  const portfolios = new Set([...portfoliosOf(store, trader), ...rows.map((r) => r.portfolio).filter((p): p is string => !!p)]), many = portfolios.size > MAX_PORTFOLIOS;
  const chains = new Map(many ? [] : [...portfolios].map((p) => [p, chainView(data, p, trader)] as const));
  const legs = [...chains].flatMap(([p, c]) => [...(c?.legs.keys() ?? [])].map((m) => [p, m] as const));
  const histories = (many ? [] : prove(store, data, status, rows, portfolios, !cut, legs, market)).map((b) => {
    const f = foldOne(b.rows, b.until), c = chains.get(b.portfolio) ?? null, held = c?.legs.get(b.market) ?? 0n, covers = c !== null && c.slot >= b.last;
    // a stored read that is not older than the last move and does not show what the fills add up to: something else moved it. Nothing of this history is proven then.
    return { b, f, c, held, covers, wrong: !f.broken && covers && held !== f.pos };
  });
  return { rows, histories, gap: listGap(store, status, portfolios, cut, market) };
}

export function positionsOf(store: LocalLeanStore, data: MarketData | null, trader: string, status: Status): Positions {
  const { histories, gap } = walletOf(store, data, trader, status), positions: PositionOut[] = [];
  let odd: string | null = null;
  for (const { b, f, c, held, covers, wrong } of histories) {
    if (b.state === "ended") continue; // Core resolves a market only when no position is left in it (Resolve.lean), and closes only a resolved one
    if (covers ? held === 0n : b.gone || flatBefore(b, f)) { if (wrong) odd = WHY.chain; continue; } // no position: as read, cleared, or flat before anybody could clear it
    // a stored read is no statement about a market in which positions end unseen, nor about more than what the history reaches; units are contracts only while no side was cut
    const read = covers && c !== null && b.state === "active" && !b.reused && c.slot <= b.at, units = unitsRefused(b, b.at) === null;
    const from = read ? { source: "stored-read" as const, readSlot: c.slot, readAgeMs: c.ageMs } : { source: null, readSlot: null, readAgeMs: null };
    const bad = f.broken ?? f.unsure ?? (wrong ? WHY.chain : null);
    if (bad) {
      positions.push({ portfolio: b.portfolio, market: b.market, side: read ? (held > 0n ? "long" : "short") : null, size: read && units ? abs(held).toString() : null, entryPriceE6: null, entryRounded: null, entryExact: null, fills: null, openedAt: null, lastFillSlot: f.lastSlot, proof: "unknown", reason: bad, ...from, exactAt: !read ? null : units && !wrong ? b.at : c.slot });
      continue;
    }
    if (f.pos === 0n) continue;
    const size = abs(f.pos), den = size * f.costDen, g = gcd(f.cost, den);
    positions.push({ portfolio: b.portfolio, market: b.market, side: f.pos > 0n ? "long" : "short", size: size.toString(), entryPriceE6: (f.cost / den).toString(), entryRounded: f.cost % den !== 0n, entryExact: { num: (f.cost / g).toString(), den: (den / g).toString() },
      fills: f.fills, openedAt: f.openedAt, lastFillSlot: f.lastSlot, proof: "fold-only", reason: read ? null : "the size was not checked against a portfolio read taken after the last fill", ...from, source: read ? "stored-read" : "fills", exactAt: b.at });
  }
  const reason = gap ?? odd;
  return { trader, positions, throughSlot: status.slot, complete: reason === null, reason, funding: { known: false, reason: FUNDING_REASON } };
}

/** `data`: with it, a stored read that contradicts the fold, or a market not known to be active, takes the proof away here too */
export function fillsOf(store: LocalLeanStore, trader: string, market: string | undefined, limit: number, status: Status, data: MarketData | null = null): Fills {
  const { rows, histories, gap } = walletOf(store, data, trader, status, market), shown = rows.slice(-limit);
  const results = new Map<FoldRow, RowResult>(), proofs = new Map<FoldRow, Proof>(), checked = new Map<FoldRow, number>();
  let missing = gap ?? (rows.some((r) => !r.portfolio) ? WHY.orphan : null), through = status.slot;
  for (const { b, f, c, covers, wrong } of histories) {
    for (const [r, x] of f.results) { results.set(r, wrong ? { real: null, rounded: false, closed: null, reason: WHY.chain } : x); proofs.set(r, b); if (!wrong && !f.broken && covers && c !== null && c.slot <= b.at) checked.set(r, c.slot); }
    if (f.broken || f.pos !== 0n) through = Math.min(through, b.at); // a clear (Op 13) is in no listing: a position may have got one as soon as the market was not read as active any more
    missing ??= b.missing ?? (wrong ? WHY.chain : null) ?? (b.state !== "active" && !flatBefore(b, f) ? (b.state === "unread" ? WHY.unreadMarket : WHY.windDown) : null);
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
    const unsized = r.old ? WHY.old : r.liquidation ? unitsRefused(proofs.get(r), r.slot, r.event) : null; // what a liquidation or takeover closed is recorded in units
    return {
      sig: r.sig, ordinal: r.ordinal, portfolio: r.portfolio ?? null, market: r.market, side: r.side, size: unsized ? null : r.size, priceE6: price,
      priceReason: price !== null ? null : unsized ?? (r.liquidation ? WHY.mark : closeOnly(r) ? WHY.noPrice : "the fill was recorded without a price"), slot: r.slot, at: r.at, liquidation: r.liquidation,
      realizedPnlAtoms: real === null ? null : real.toString(), realizedRounded: real === null ? null : x!.rounded, realizedReason: real === null ? x?.reason ?? gap ?? WHY.orphan : null,
      feeAtoms: closeOnly(r) || reused(r.market) ? null : r.feeAtoms ?? null, feeTakerAtoms: t.fee, feeReason: t.why, fundingAtoms: null, fundingReason: FUNDING_REASON, readSlot: checked.get(r) ?? null,
    };
  });
  return { trader, fills, throughSlot: through, complete: missing === null, reason: missing, realizedBasis: REALIZED_BASIS };
}
