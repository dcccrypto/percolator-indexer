/**
 * data-path-1224 (steer sta54118, ui-bench F07/F08): what the history of one wallet adds up to, and how far that can be trusted.
 *
 *   GET /lean/positions?trader=  one entry per open position: the average entry price of the fills since it was last flat, and a `proof`
 *   GET /lean/fills?trader=      the wallet's fills, newest first, each with realised profit, fee and funding, or `null` and why
 *
 * Everything is folded from the fills the indexer holds, in chain order (slot, then the order inside the transaction). A figure is given only when it is
 * proven; otherwise it is `null` with a reason. Display only: nothing here is a margin or an order limit (those read the chain).
 *   - entry price: volume-weighted average of the opens and adds; a reduce keeps the average; a turn round opens at its own price.
 *   - proof "chain-matched": the indexer holds a read of the portfolio taken after the last fill and its size for this market equals the fold's.
 *     "fold-only": no such read yet; the reader compares the size with the chain itself (as the app does) before showing it.
 *     No entry price: a liquidation or takeover that the fills do not explain (size mismatch), fills of one slot that cannot be ordered, a gap in the history.
 *   - realised profit of a fill: gross, in quote atoms, (price - average entry) x closed size; null for a liquidation (it closes at the mark, with a
 *     liquidation fee the history does not carry) and when the fold of that market is not proven.
 *   - fee: the market's measured fee credit of that fill (`fee_atoms`, null when it could not be attributed to one instruction); `fee_taker_atoms` only when the
 *     measured figure is exactly two fees of the Core's rule (both sides charged: the taker's share is half) or zero.
 *   - funding: not in the history (it is settled inside the portfolio); null with that reason.
 */
import type { LocalLeanStore } from "./local-store.js";
import type { MarketData } from "./marketData.js";
import { SIDE, readRwPortfolio } from "./layout.js";

const E6 = 1_000_000n;
const abs = (x: bigint) => (x < 0n ? -x : x);

export interface FoldRow { market: string; side: "long" | "short" | null; size: string | null; price: number | null; liquidation: boolean; kind: string; sig: string; ordinal: number; slot: number | null; at: string | null }
export interface FillOut {
  sig: string; ordinal: number; market: string; side: string | null; size: string | null; priceE6: string | null; slot: number | null; at: string | null; liquidation: boolean;
  realizedPnlAtoms: string | null; realizedReason: string | null;
  feeAtoms: string | null; feeTakerAtoms: string | null; feeReason: string | null;
  fundingAtoms: null; fundingReason: string;
}
export interface PositionOut {
  market: string; side: "long" | "short"; size: string; entryPriceE6: string | null; fills: number; openedAt: string | null; lastFillSlot: number | null;
  proof: "chain-matched" | "fold-only" | "unknown"; reason: string | null; chain: { size: string; slot: number } | null;
}
export const FUNDING_REASON = "funding is settled inside the portfolio and is not carried by the transaction history";

const px = (r: FoldRow): bigint | null => (r.price !== null && r.price > 0 ? BigInt(Math.round(r.price * 1e6)) : null);
const signed = (r: FoldRow): bigint | null => (r.side === null || r.size === null || !/^\d+$/.test(r.size) ? null : r.side === "long" ? BigInt(r.size) : -BigInt(r.size));

interface MarketFold { pos: bigint; cost: bigint; fills: number; openedAt: string | null; lastSlot: number | null; unsure: string | null; /** sticky: an ordering doubt at any time makes this market's realised figures unproven, also after the position went flat */ everUnsure: string | null; broken: string | null; realized: Map<FoldRow, bigint | null> }

/** rows of ONE wallet, oldest first (slot, then ordinal); the fold per market */
export function foldFills(rows: readonly FoldRow[]): Map<string, MarketFold> {
  const out = new Map<string, MarketFold>();
  const groups = new Map<string, FoldRow[]>(); // per market, the rows of one slot: their order across transactions is not known
  for (const r of rows) {
    let m = out.get(r.market);
    if (!m) out.set(r.market, (m = { pos: 0n, cost: 0n, fills: 0, openedAt: null, lastSlot: null, unsure: null, everUnsure: null, broken: null, realized: new Map() }));
    if (m.broken) { m.realized.set(r, null); continue; }
    // a leg cleared or claimed after the market resolved: the position is gone whole, at a settlement the fills do not carry
    if (r.kind === "settlement") { if (m.pos !== 0n) { m.fills++; m.lastSlot = r.slot ?? m.lastSlot; } m.pos = 0n; m.cost = 0n; m.openedAt = null; m.unsure = null; m.realized.set(r, null); continue; }
    const d = signed(r), p = px(r);
    if (d === null) { m.broken = "a fill without a usable side or size"; m.realized.set(r, null); continue; }
    const q = abs(d);
    // a liquidation closes at the mark: the size is exact, the price is not a fill price (the average entry does not depend on it)
    if (r.liquidation || r.kind !== "trade") {
      if (m.pos === 0n || (m.pos > 0n) === (d > 0n)) { m.broken = "a liquidation or close that the fills before it do not explain"; m.realized.set(r, null); continue; }
      if (q > abs(m.pos)) { m.broken = "a liquidation larger than the position the fills explain"; m.realized.set(r, null); continue; }
      m.cost -= (m.cost * q) / abs(m.pos); m.pos += d; m.fills++; m.lastSlot = r.slot ?? m.lastSlot; m.realized.set(r, null);
      if (m.pos === 0n) { m.cost = 0n; m.openedAt = null; }
      continue;
    }
    if (p === null) { m.broken = "a fill without a price"; m.realized.set(r, null); continue; }
    const key = `${r.market}|${r.slot ?? "?"}`, g = groups.get(key) ?? [];
    if (!r.slot) m.unsure = "a fill whose slot is not known";
    if (g.length && g.some((x) => x.sig !== r.sig && (x.side !== r.side))) m.unsure = "fills of different transactions in one slot with opposite sides: their order is not known";
    g.push(r); groups.set(key, g);
    const before = m.pos;
    let real: bigint | null = null;
    if (m.pos === 0n || (m.pos > 0n) === (d > 0n)) { // opens or adds
      if (m.pos === 0n) m.openedAt = r.at;
      m.cost += q * p; real = 0n;
    } else if (q <= abs(m.pos)) { // reduces: the average stays
      const closedCost = (m.cost * q) / abs(m.pos);
      real = ((q * p - closedCost) * (m.pos > 0n ? 1n : -1n)) / E6; m.cost -= closedCost;
    } else { // turns round: the old position closes whole, the rest opens at this price
      const closedCost = m.cost;
      real = ((abs(m.pos) * p - closedCost) * (m.pos > 0n ? 1n : -1n)) / E6;
      m.cost = (q - abs(m.pos)) * p; m.openedAt = r.at;
      if (g.length > 1) m.unsure = "a position turned round inside one slot";
    }
    m.pos += d; m.fills++; m.lastSlot = r.slot ?? m.lastSlot;
    if (m.pos === 0n) { m.cost = 0n; m.openedAt = null; if (m.unsure) m.everUnsure = m.unsure; m.unsure = null; }
    if (m.unsure) m.everUnsure = m.unsure;
    m.realized.set(r, real);
  }
  return out;
}

const feeOnce = (size: bigint, priceE6: bigint, bps: bigint): bigint => ((((size * priceE6 + E6 - 1n) / E6) * bps) + 9_999n) / 10_000n;

export interface Positions { trader: string; positions: PositionOut[]; throughSlot: number; complete: boolean; funding: { known: false; reason: string } }

export function loadFills(store: LocalLeanStore, trader: string, limit = 2000): FoldRow[] {
  const rows = store.db.prepare(`SELECT t.slab_address market, t.side side, t.size size, t.price price, t.is_liquidation liq, COALESCE(t.kind,'trade') kind, t.tx_signature sig, t.leg_index ord, s.slot slot, t.created_at at
    FROM trades t LEFT JOIN seen s ON s.signature=t.tx_signature WHERE t.trader=? ORDER BY COALESCE(s.slot, 0) DESC, t.created_at DESC, t.leg_index DESC LIMIT ?`).all(trader, limit + 1) as { market: string; side: string | null; size: string | null; price: number | null; liq: number; kind: string; sig: string; ord: number; slot: number | null; at: string | null }[];
  const cut = rows.length > limit;
  const list = rows.slice(0, limit).reverse().map((r) => ({ market: r.market, side: r.side === "long" || r.side === "short" ? r.side : null, size: r.size, price: r.price, liquidation: !!r.liq, kind: r.kind, sig: r.sig, ordinal: r.ord, slot: r.slot, at: r.at }) as FoldRow);
  // legs cleared or claimed at resolution leave no trade row (a wind-down clear does, and is then already in the list)
  const have = new Set(list.map((r) => `${r.sig}|${r.market}`));
  const settled = store.db.prepare(`SELECT e.signature sig, e.slab_address market, e.slot slot, e.block_time at FROM lean_events e WHERE e.actor=? AND e.kind IN ('dead_leg_cleared','resolved_claim') AND e.slab_address IS NOT NULL`).all(trader) as { sig: string; market: string; slot: number; at: string | null }[];
  for (const e of settled) if (!have.has(`${e.sig}|${e.market}`)) list.push({ market: e.market, side: null, size: null, price: null, liquidation: false, kind: "settlement", sig: e.sig, ordinal: 0, slot: e.slot, at: e.at });
  list.sort((a, b) => (a.slot ?? 0) - (b.slot ?? 0) || (a.at ?? "").localeCompare(b.at ?? "") || a.ordinal - b.ordinal);
  (list as FoldRow[] & { cut?: boolean }).cut = cut;
  return list;
}

/** the portfolio read the indexer holds for `trader` (any of its fills names it), and its leg sizes by market */
function chainView(store: LocalLeanStore, data: MarketData | null, trader: string): { slot: number; legs: Map<string, bigint> } | null {
  if (!data) return null;
  const e = store.db.prepare("SELECT subject FROM lean_events WHERE actor=? AND kind IN ('fill','liquidation') AND subject IS NOT NULL ORDER BY slot DESC LIMIT 1").get(trader) as { subject: string } | undefined;
  const snap = e && data.snapshot(e.subject);
  const p = snap ? readRwPortfolio(snap.data) : null;
  if (!snap || !p || p.owner !== trader) return null;
  return { slot: snap.slot, legs: new Map(p.legs.filter((l) => l.side !== SIDE.FLAT).map((l) => [l.market, l.side === SIDE.LONG ? l.rawBasis : -l.rawBasis])) };
}

export function positionsOf(store: LocalLeanStore, data: MarketData | null, trader: string, status: { slot: number; complete: boolean }): Positions {
  const rows = loadFills(store, trader), cut = (rows as FoldRow[] & { cut?: boolean }).cut === true;
  const folds = foldFills(rows), chain = chainView(store, data, trader);
  const positions: PositionOut[] = [];
  for (const [market, m] of folds) {
    const held = chain?.legs.get(market) ?? 0n;
    if (m.pos === 0n && held === 0n) continue;
    const side = (m.pos !== 0n ? m.pos : held) > 0n ? "long" : "short";
    const base = { market, side: side as "long" | "short", size: abs(m.pos !== 0n ? m.pos : held).toString(), fills: m.fills, openedAt: m.openedAt, lastFillSlot: m.lastSlot };
    const chainSize = chain ? { size: held.toString(), slot: chain.slot } : null;
    const bad = cut ? "more fills than the indexer folds at once" : m.broken ?? m.unsure ?? (!status.complete ? "the indexer is still catching up: fills may be missing" : null);
    if (bad) { positions.push({ ...base, entryPriceE6: null, proof: "unknown", reason: bad, chain: chainSize }); continue; }
    const covers = chain && m.lastSlot !== null && chain.slot >= m.lastSlot;
    if (covers && held !== m.pos) { positions.push({ ...base, entryPriceE6: null, proof: "unknown", reason: "the fills do not add up to the position on chain (a takeover, an ADL or a fill the indexer has not read)", chain: chainSize }); continue; }
    if (m.pos === 0n) continue; // flat in the fold and on chain (or the chain read is older: the fold says flat)
    positions.push({ ...base, entryPriceE6: (m.cost / abs(m.pos)).toString(), proof: covers ? "chain-matched" : "fold-only", reason: covers ? null : "the size was not checked against a chain read taken after the last fill", chain: chainSize });
  }
  // a position the chain holds that no fill explains (a takeover, a transfer): listed, without an entry price
  if (chain) for (const [market, held] of chain.legs) if (held !== 0n && !positions.some((x) => x.market === market) && (folds.get(market)?.pos ?? 0n) === 0n) positions.push({ market, side: held > 0n ? "long" : "short", size: abs(held).toString(), entryPriceE6: null, fills: 0, openedAt: null, lastFillSlot: null, proof: "unknown", reason: "no fill of this wallet explains this position (a takeover or a transfer)", chain: { size: held.toString(), slot: chain.slot } });
  return { trader, positions, throughSlot: status.slot, complete: status.complete, funding: { known: false, reason: FUNDING_REASON } };
}

export function fillsOf(store: LocalLeanStore, trader: string, market: string | undefined, limit: number, status: { complete: boolean }): { trader: string; fills: FillOut[]; complete: boolean } {
  const rows = loadFills(store, trader), cut = (rows as FoldRow[] & { cut?: boolean }).cut === true;
  const folds = foldFills(rows);
  const fees = new Map<string, { atoms: string | null }>();
  for (const e of store.db.prepare("SELECT signature s, json_extract(row,'$.detail.fill_ordinal') o, json_extract(row,'$.detail.fee_atoms') f FROM lean_events WHERE actor=? AND kind='fill'").all(trader) as { s: string; o: number | null; f: string | null }[]) fees.set(`${e.s}|${e.o}`, { atoms: e.f === null ? null : String(e.f) });
  const bps = new Map<string, bigint | null>();
  const bpsOf = (m: string): bigint | null => {
    if (!bps.has(m)) { const r = store.db.prepare("SELECT json_extract(row,'$.trading_fee_bps') b FROM markets WHERE slab_address=?").get(m) as { b: number | null } | undefined; bps.set(m, r?.b === null || r?.b === undefined ? null : BigInt(r.b)); }
    return bps.get(m)!;
  };
  const out: FillOut[] = [];
  for (let i = rows.length - 1; i >= 0 && out.length < limit; i--) {
    const r = rows[i];
    if (market && r.market !== market) continue;
    if (r.kind === "settlement") continue;
    const f = folds.get(r.market)!, real = f.realized.get(r) ?? null;
    const proven = !cut && !f.broken && !f.everUnsure && status.complete;
    const realizedReason = r.liquidation || r.kind !== "trade" ? "a liquidation closes at the mark, with a liquidation fee the history does not carry" : cut ? "more fills than the indexer folds at once" : f.broken ?? f.everUnsure ?? (!status.complete ? "the indexer is still catching up" : null);
    const fee = !r.liquidation && r.kind === "trade" ? fees.get(`${r.sig}|${r.ordinal}`) : undefined;
    let feeTaker: string | null = null, feeReason: string | null = null;
    if (r.liquidation || r.kind !== "trade") feeReason = "a liquidation's fee is not carried by the history";
    else if (!fee || fee.atoms === null) feeReason = "the market's fee credit could not be attributed to this fill alone";
    else {
      const p = px(r), b = bpsOf(r.market), q = r.size && /^\d+$/.test(r.size) ? BigInt(r.size) : null;
      if (fee.atoms === "0") feeTaker = "0";
      else if (p !== null && b !== null && q !== null && BigInt(fee.atoms) === 2n * feeOnce(q, p, b)) feeTaker = feeOnce(q, p, b).toString();
      else feeReason = "the measured fee is not exactly two fees of the Core's rule: the taker's share is not provable";
    }
    out.push({
      sig: r.sig, ordinal: r.ordinal, market: r.market, side: r.side, size: r.size, priceE6: px(r)?.toString() ?? null, slot: r.slot, at: r.at, liquidation: r.liquidation,
      realizedPnlAtoms: proven && real !== null && !r.liquidation && r.kind === "trade" ? real.toString() : null, realizedReason: proven && real !== null && !r.liquidation && r.kind === "trade" ? null : realizedReason,
      feeAtoms: fee?.atoms ?? null, feeTakerAtoms: feeTaker, feeReason, fundingAtoms: null, fundingReason: FUNDING_REASON,
    });
  }
  return { trader, fills: out, complete: status.complete };
}
