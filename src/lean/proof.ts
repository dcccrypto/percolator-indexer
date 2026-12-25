/**
 * What the indexer can prove about one wallet: the ONE place that decides whether a figure may be shown. positions.ts only does the arithmetic, and gets every figure through this.
 *
 * A figure is exact when EVERYTHING it depends on is known, so each history (one portfolio in one market) has to bring the whole list of evidence; what is not shown is missing, also when nothing says so:
 *   listed   everything that names the Dex was listed up to a slot (`Status.slot`), without a gap, and everything listed is read (live.ts). What is known to exist and is not read ends every proof at its slot.
 *   begun    the creation of the market (Op 2) and the opening of the portfolio (Op 5) are recorded: a listing is cut at its start only, so nothing after them is missing
 *   read     every instruction that may have moved it left a row, or a marker that ends the proof (decode.ts, `rwMoves`)
 *   whose    the rows are its own fills, recorded by rules that prove price and size; the address held one market only
 *   units    nobody cut its side before (a liquidation closes contracts of the other side and leaves the units)
 *   seen     the market was READ as active: in a market that is not, Core's Op 13 closes anybody's position in a transaction that names no dex and is never listed
 * `Proof.until` is the first slot for which one of them fails, with the reason; figures that rest on earlier slots stay. `Proof.at` is the slot the proof reaches: an open position is exact as of that slot, not now.
 */
import type { LocalLeanStore } from "./local-store.js";
import type { MarketData } from "./marketData.js";

/** portfolios of one wallet looked at: the bound on the work of one request */
export const MAX_PORTFOLIOS = 50;
const LIQ_LEG_BASE = 1000, WIND_DOWN_LEG_BASE = 100_000, FILL_INNER_BASE = 1_000_000;
const NEVER = Number.MAX_SAFE_INTEGER;

export interface FoldRow {
  market: string;
  /** trade: the direction of the fill. Liquidation: the side of the position that was closed (as the decoder writes it). Wind-down close: the direction of the closing trade. */
  side: "long" | "short" | null;
  size: string | null; price: number | null; liquidation: boolean; kind: string; sig: string; ordinal: number; slot: number | null; at: string | null;
  portfolio?: string | null; feeAtoms?: string | null; markE6?: string | null; /** the fill went through a RiskController */ rc?: boolean; /** recorded by older rules, which may have got its price or size wrong */ old?: boolean;
  /** the price as the event has it, exact; `price` is a floating-point number */ priceE6?: string | null; /** the key of the event of this row */ event?: string;
}

export const WHY = {
  cut: "more fills than the indexer folds at once",
  many: "more portfolios than the indexer folds at once",
  order: "fills of different transactions in one slot: their order is not known, and it changes the result",
  slot: "a fill whose slot is not known",
  adl: "a liquidation in this market may have cut the position (ADL): its size in contracts is not in the history",
  units: "a liquidation in this market may have cut this side before: what was closed is known in units, not in contracts",
  unresolved: "a transaction that moved, or may have moved, this position could not be read",
  waiting: "a transaction is known and could not be read yet: whom it moved is not known",
  behind: "the indexer has not read everything up to the last move of this position",
  skipped: "a transaction could not be read and was given up on: a fill may be missing",
  catching: "the indexer is still catching up: fills may be missing",
  begin: "the RPC did not list the beginning of this Dex: older fills and portfolios may be missing",
  opening: "the opening of this portfolio is not recorded: what it did before the recorded history is not known",
  creation: "the creation of this market is not recorded: what happened in it before the recorded history is not known",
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
} as const;

/** what the indexing loop vouches for (live.ts `Indexer.status()`) */
export interface Status {
  /** everything that names the Dex up to this slot was listed and read; -1 = nothing is known */
  slot: number;
  /** the history is read (not catching up, a recent pass, nothing given up on in the last day) */
  complete: boolean;
  /** the slot of the oldest transaction that is known to exist and could not be read; null = none */
  unread?: number | null;
}

/** something that ends the proof from `slot` on */
export interface Taint { slot: number; reason: string }

/** the proof of one portfolio in one market */
export interface Proof {
  portfolio: string; market: string; rows: FoldRow[];
  /** nothing that rests on this slot or a later one is proven; null = proven up to `at` */
  until: Taint | null;
  /** everything after which units may not be contracts any more; `event` = the liquidation itself, which does not cut the position it closes */
  cuts: (Taint & { event?: string })[];
  /** the proof reaches this slot: the history is whole and the market was active up to there */
  at: number;
  /** the last slot in which something is known to have moved it (a read of the portfolio must not be older) */
  last: number;
  /** the leg was cleared, and nothing touched it after that */
  gone: boolean;
  /** `activeSlot`: the market was active up to there */
  state: "active" | "winding-down" | "ended" | "unread"; activeSlot: number;
  reused: boolean;
  /** something of this portfolio's here is not, or may not be, in the wallet's list of fills */
  missing: string | null;
}

/** what is missing in the recorded history as a whole, whoever asks; it leaves nothing proven. A transaction that was given up on stays missing for good (its slot is not known). */
const historyGap = (store: LocalLeanStore, status: Status): string | null => (store.skipped() > 0 ? WHY.skipped : status.complete ? null : WHY.catching);

/**
 * Why the list for this wallet may lack something that no row, no portfolio and no market shows; null = it does not. `complete` in an answer is `true` only when this is null.
 * The Dex's own creation (Op 0) is the first transaction that can name it: with it recorded, the listing was whole from the start, and every portfolio and owner is known.
 */
export function listGap(store: LocalLeanStore, status: Status, portfolios: ReadonlySet<string>, cut: boolean, market?: string): string | null {
  const { db } = store, known = JSON.stringify([...portfolios]);
  return historyGap(store, status) ?? (status.unread !== null && status.unread !== undefined ? WHY.waiting : null) ?? (portfolios.size > MAX_PORTFOLIOS ? WHY.many : null) ?? (cut ? WHY.cut : null)
    ?? (db.prepare("SELECT 1 FROM lean_events WHERE kind='dex_init' LIMIT 1").get() ? null : WHY.begin)
    // a marker without a market shows in no market; one that names no portfolio may be about anybody
    ?? (db.prepare("SELECT 1 FROM lean_events INDEXED BY ev_unread_anon WHERE kind='unresolved_fill' AND json_extract(row,'$.detail.portfolios[0]') IS NULL AND (?1 IS NULL OR slab_address IS NULL OR slab_address=?1) LIMIT 1").get(market ?? null)
      ?? [0, 1].map((i) => db.prepare(`SELECT 1 FROM json_each(?) p JOIN lean_events e INDEXED BY ev_unread_p${i} ON json_extract(e.row,'$.detail.portfolios[${i}]')=p.value WHERE e.kind='unresolved_fill' AND e.slab_address IS NULL LIMIT 1`).get(known)).find((x) => x) ? WHY.unresolved : null);
}

/**
 * What is known of the market(s) at an address. Core closes an empty market (Op 26) and lets the holder of the key create another one there (Op 2), so an address is one market only when it was created
 * once and every read of it showed that one: Core's number of a market is never given twice in a dex. `born`: the slot of its creation; 0 = it is not recorded.
 */
export function lifeOf(store: LocalLeanStore, data: MarketData | null, m: string): { reused: boolean; born: number } {
  const made = store.db.prepare("SELECT slot, subject dex, json_extract(row,'$.detail.market_id') id FROM lean_events WHERE kind='market_created' AND slab_address=? LIMIT 2").all(m) as { slot: number; dex: string | null; id: string | null }[], now = data?.identity(m);
  const other = made.length === 1 && !!now && ((made[0].id !== null && now.id !== undefined && String(made[0].id) !== now.id) || (made[0].dex !== null && now.dex !== undefined && made[0].dex !== now.dex));
  return { reused: made.length > 1 || !!now?.reused || other, born: made.length === 1 ? made[0].slot : 0 };
}

/** the portfolio, the exact price, the measured fee and the mark of each row, from the event the decoder wrote with it (none, or not exactly one: the portfolio stays unknown) */
export function attach(store: LocalLeanStore, rows: readonly FoldRow[]): void {
  const oldTo = store.exactAfter(), old = (r: FoldRow) => (r.slot || 0) <= oldTo;
  type Ev = { sig: string; market: string; kind: string; ix: number; n: number; subject: string | null; row: string };
  const by = new Map<string, Ev[]>(); // one read for all rows: a query per row cost four times as much
  for (const e of store.db.prepare("SELECT signature sig, slab_address market, kind, ix_index ix, inner_index n, subject, row FROM lean_events WHERE signature IN (SELECT value FROM json_each(?)) AND kind IN ('fill','liquidation','dead_leg_cleared')").all(JSON.stringify([...new Set(rows.map((r) => r.sig))])) as Ev[]) {
    const k = `${e.sig}|${e.market}`, l = by.get(k); if (l) l.push(e); else by.set(k, [e]);
  }
  for (const r of rows) {
    if (closed(r) && old(r)) r.old = true;
    const e = (by.get(`${r.sig}|${r.market}`) ?? []).map((x) => ({ ...x, d: (JSON.parse(x.row).detail ?? {}) as { fill_ordinal?: number; exec_price_e6?: string; fee_atoms?: string | null; mark_price_e6?: string; at_mark?: boolean; via?: string; matcher_ctx?: string } })).filter((x) =>
      r.liquidation ? x.kind === "liquidation" && LIQ_LEG_BASE + x.ix * 100 + x.n - FILL_INNER_BASE === r.ordinal
      : r.kind === "trade" ? x.kind === "fill" && x.d.fill_ordinal === r.ordinal
      : x.kind === "dead_leg_cleared" && WIND_DOWN_LEG_BASE + x.ix === r.ordinal);
    if (e.length !== 1) continue;
    r.portfolio = e[0].subject; r.event = `${e[0].sig}|${e[0].ix}|${e[0].n}`;
    if (r.kind !== "trade" || r.liquidation) continue;
    const { d } = e[0];
    r.priceE6 = d.exec_price_e6 ?? null; r.feeAtoms = d.fee_atoms ?? null; r.rc = d.via === "RiskController"; if (d.matcher_ctx && old(r)) r.old = true;
    r.markE6 = d.mark_price_e6 ?? (d.at_mark ? exactPrice(r)?.toString() ?? null : null);
  }
}
/** a price in E6. The floating-point price of a trade row gives it back exactly below 2^51 only; above that it needs the event's own number. */
export const exactPrice = (r: FoldRow): bigint | null => {
  if (r.priceE6) return /^[1-9]\d*$/.test(r.priceE6) ? BigInt(r.priceE6) : null;
  const p = r.price === null ? 0 : Math.round(r.price * 1e6);
  return p > 0 && p < 2 ** 51 ? BigInt(p) : null;
};

const closed = (r: FoldRow) => r.liquidation || r.kind !== "trade";
const least = (...xs: (number | null)[]): number | null => xs.reduce((a, x) => (x === null ? a : a === null ? x : Math.min(a, x)), null);

/** the portfolios the history names as this wallet's */
export function portfoliosOf(store: LocalLeanStore, trader: string): string[] {
  return (store.db.prepare(`SELECT subject p FROM lean_events INDEXED BY ev_open_owner WHERE kind='portfolio_open' AND actor=?1 UNION SELECT json_extract(row,'$.detail.short_portfolio') p FROM lean_events INDEXED BY ev_short_owner WHERE kind='fill' AND json_extract(row,'$.detail.short_owner')=?1
    UNION SELECT json_extract(row,'$.detail.takeover_portfolio') p FROM lean_events INDEXED BY ev_takeover_owner WHERE kind='liquidation' AND json_extract(row,'$.detail.takeover_owner')=?1 LIMIT ${MAX_PORTFOLIOS + 1}`).all(trader) as { p: string | null }[]).map((r) => r.p).filter((p): p is string => !!p);
}

/**
 * The proof of every (portfolio, market) that the recorded history touches, for these portfolios, and of the `legs` a stored read holds (perhaps without any history); `only` = one market.
 * Every lookup is an index seek or a covering read of this portfolio's own rows, so the answer does not get slower with what other wallets do.
 * `whole`: `rows` are all fills of the wallet (not cut off). `data` null: the caller holds no market reads (tools, tests of the fold); the service always passes them, and then a market that was not read proves nothing.
 */
export function prove(store: LocalLeanStore, data: MarketData | null, status: Status, rows: readonly FoldRow[], portfolios: Iterable<string>, whole: boolean, legs: readonly (readonly [string, string])[] = [], only?: string): Proof[] {
  const { db } = store, proofs = new Map<string, Proof>(), cleared = new Map<Proof, number>(), moved = new Map<Proof, number>();
  const proof = (portfolio: string, market: string) => { const k = `${portfolio}|${market}`; let b = proofs.get(k); if (!b) proofs.set(k, (b = { portfolio, market, rows: [], until: null, cuts: [], at: status.slot, last: -1, gone: false, activeSlot: -1, state: "active", reused: false, missing: null })); return b; };
  const ends = (b: Proof, slot: number, reason: string) => { if (!b.until || slot < b.until.slot) b.until = { slot, reason }; };
  const cuts = (b: Proof, slot: number, reason: string, event?: string) => { ends(b, slot, reason); b.cuts.push({ slot, reason, event }); };
  const move = (b: Proof, slot: number) => { b.last = Math.max(b.last, slot); moved.set(b, Math.max(moved.get(b) ?? -1, slot)); };
  for (const r of rows) if (r.portfolio) { const b = proof(r.portfolio, r.market); b.rows.push(r); if (r.kind === "trade") move(b, r.slot ?? NEVER); else b.last = Math.max(b.last, r.slot ?? 0); }
  type Span = { m: string | null; lo: number; hi: number };
  const at = only ? "=?" : "IS NOT ?", mk = only ?? null; // one market, or every row that names one
  // INDEXED BY: when one portfolio is most of the table (a maker) the planner would rather read it all
  // the other side of a fill has no row of its own (decodeRewrite.ts: one row per fill, the buyer's or the taker's)
  const seller = db.prepare(`SELECT slab_address m, MIN(slot) lo, MAX(slot) hi FROM lean_events INDEXED BY ev_short_pfl WHERE kind='fill' AND json_extract(row,'$.detail.short_portfolio')=? AND subject IS NOT ? AND slab_address ${at} GROUP BY slab_address`);
  const maker = db.prepare(`SELECT slab_address m, MIN(slot) lo, MAX(slot) hi FROM lean_events INDEXED BY ev_lp_pfl WHERE kind IN ('fill','rc_split','rc_drain') AND json_extract(row,'$.detail.lp_portfolio')=? AND slab_address ${at} GROUP BY slab_address`);
  const taker = db.prepare(`SELECT slab_address m, MIN(slot) lo, MAX(slot) hi FROM lean_events INDEXED BY ev_takeover_pfl WHERE kind='liquidation' AND json_extract(row,'$.detail.takeover_portfolio')=? AND slab_address ${at} GROUP BY slab_address`);
  const own = db.prepare(`SELECT kind k, slab_address m, slot s, signature sig, block_time at FROM lean_events INDEXED BY ev_leg_moves WHERE subject=? AND kind IN ('dead_leg_cleared','resolved_claim','rc_split','rc_drain') AND slab_address ${at}`);
  const count = db.prepare(`SELECT slab_address m, COUNT(*) c FROM lean_events INDEXED BY ev_fill_subject WHERE subject=? AND kind='fill' AND slab_address ${at} GROUP BY slab_address`);
  const opening = db.prepare("SELECT slot, signature sig FROM lean_events INDEXED BY ev_open_pfl WHERE kind='portfolio_open' AND subject=? ORDER BY slot LIMIT 1");
  // the two oldest liquidations of a market: a liquidation row is not its own cut
  const cut = db.prepare("SELECT slot, signature||'|'||ix_index||'|'||inner_index event FROM lean_events INDEXED BY ev_cut WHERE kind='liquidation' AND json_extract(row,'$.detail.mode') IS NOT 'takeover' AND slab_address=? ORDER BY slot LIMIT 2");
  // the same rule as LocalLeanStore.positionContext().netPosition, except a clear: its own event says the leg is gone. A marker without a market counts for every market.
  // Such a marker cannot be about a market that did not exist yet.
  const span = (index: string, where: string) => { const q = (f: string) => `(SELECT ${f}(slot) FROM lean_events INDEXED BY ${index} WHERE kind='unresolved_fill' AND ${where} AND slab_address IS ?1 AND slot>=?2)`; return db.prepare(`SELECT ${q("MIN")} lo, ${q("MAX")} hi`); };
  const unreadLiq = span("ev_unread_liq", "substr(json_extract(row,'$.detail.op'),1,9)='Liquidate'"), unreadAnon = span("ev_unread_anon", "json_extract(row,'$.detail.portfolios[0]') IS NULL");
  const named = [0, 1].map((i) => db.prepare(`SELECT slab_address m, MIN(slot) lo, MAX(slot) hi FROM lean_events INDEXED BY ev_unread_p${i} WHERE kind='unresolved_fill' AND json_extract(row,'$.detail.portfolios[${i}]')=? AND json_extract(row,'$.detail.op') IS NOT 'ClearDeadLeg' GROUP BY slab_address`));
  const once = new Map<string, unknown>(), of = <T>(k: string, f: () => T): T => { if (!once.has(k)) once.set(k, f()); return once.get(k) as T; };
  const reads = new Map<string, Span[]>();
  for (const p of portfolios) {
    for (const [q, args, why] of [[seller, [p, p, mk], WHY.other], [maker, [p, mk], WHY.other], [taker, [p, mk], WHY.takeover]] as const) for (const x of q.all(...args) as Span[]) if (x.m) { const b = proof(p, x.m); ends(b, x.lo, why); move(b, x.hi); b.missing ??= why === WHY.takeover ? "a takeover by this wallet is not listed" : "fills in which this wallet was the seller or the maker are not listed"; }
    for (const e of own.all(p, mk) as { k: string; m: string; s: number; sig: string; at: string | null }[]) {
      const b = proof(p, e.m);
      if (e.k.startsWith("rc_")) { ends(b, e.s, WHY.rc); move(b, e.s); b.missing ??= "a RiskController split or drain is not listed"; continue; }
      b.last = Math.max(b.last, e.s); cleared.set(b, Math.max(cleared.get(b) ?? -1, e.s));
      if (!b.rows.some((r) => r.sig === e.sig && r.kind !== "trade")) { b.rows.push({ market: e.m, side: null, size: null, price: null, liquidation: false, kind: "settlement", sig: e.sig, ordinal: 0, slot: e.s, at: e.at, portfolio: p }); if (e.k === "dead_leg_cleared") b.missing ??= "a cleared position is not listed"; }
    }
    if (whole) for (const x of count.all(p, mk) as { m: string; c: number }[]) if (x.m) { const b = proof(p, x.m); if (x.c !== b.rows.filter((r) => r.kind === "trade" && !r.liquidation).length) { ends(b, 0, WHY.orphan); b.missing ??= WHY.orphan; } }
    const u = named.flatMap((q) => q.all(p) as Span[]);
    if (u.length) reads.set(p, u);
    for (const x of u) if (x.m && (!only || x.m === only)) proof(p, x.m);
  }
  for (const [p, m] of legs) if (!only || m === only) proof(p, m);
  const orphans = new Set(rows.filter((r) => !r.portfolio).map((r) => r.market)), gap = historyGap(store, status);
  const fromStart = of("dex", () => !!db.prepare("SELECT 1 FROM lean_events WHERE kind='dex_init' LIMIT 1").get());
  for (const b of proofs.values()) {
    const m = b.market, life = of(`life|${m}`, () => lifeOf(store, data, m));
    b.rows.sort((x, y) => (x.slot || NEVER) - (y.slot || NEVER)); // stable: the order of loadFills inside a slot
    // listed: the whole history is read, and nothing that is known is missing
    if (gap) cuts(b, 0, gap);
    if (!whole) ends(b, 0, WHY.cut);
    if (status.unread !== null && status.unread !== undefined) cuts(b, status.unread, WHY.waiting);
    // begun: it is known from its first moment
    if (life.reused) { b.reused = true; b.missing ??= WHY.reused; }
    else if (life.born === 0) { cuts(b, 0, WHY.creation); b.missing ??= WHY.creation; }
    const open = of(`open|${b.portfolio}`, () => opening.get(b.portfolio) as { slot: number; sig: string } | undefined), first = b.rows[0];
    // (the address of a closed portfolio may be used again: an opening after a row is not the opening of that row's portfolio)
    if (!open || (first && ((first.slot ?? 0) < open.slot || (first.slot === open.slot && !fromStart && b.rows.some((r) => r.slot === open.slot && r.sig !== open.sig))))) { ends(b, 0, WHY.opening); b.missing ??= WHY.opening; }
    // whose: every row is one of its fills, under rules that prove it
    if (orphans.has(m)) ends(b, 0, WHY.orphan);
    for (const r of b.rows) if (r.old) { ends(b, r.slot ?? 0, WHY.old); b.missing ??= WHY.old; }
    // units: nobody cut a side
    const adl = of(`cut|${m}`, () => cut.all(m) as { slot: number; event: string }[]);
    for (const x of adl) cuts(b, x.slot, WHY.adl, x.event);
    // read: nothing that may have moved it is without a row
    const liq = of(`liq|${m}`, () => [unreadLiq.get(m, 0), unreadLiq.get(null, life.born)] as { lo: number | null; hi: number | null }[]), anon = of(`anon|${m}`, () => [unreadAnon.get(m, 0), unreadAnon.get(null, life.born)] as { lo: number | null; hi: number | null }[]);
    const mine = (reads.get(b.portfolio) ?? []).filter((x) => x.m === null || x.m === m), lo = least(...mine.map((x) => x.lo)), side = least(...[...liq, ...anon].map((x) => x.lo));
    if (lo !== null) ends(b, lo, WHY.unresolved);
    if (side !== null) cuts(b, side, WHY.unresolved);
    if (lo !== null || side !== null) move(b, Math.max(...[...liq, ...anon, ...mine].map((x) => x.hi ?? -1)));
    if (mine.length || anon.some((x) => x.lo !== null)) b.missing ??= WHY.unresolved;
    b.gone = cleared.has(b) && cleared.get(b)! > (moved.get(b) ?? -1);
    // seen: what is read reaches its last move, in a market that was still active
    if (status.slot < b.last) cuts(b, status.slot + 1, WHY.behind);
    if (data) {
      const a = of(`act|${m}`, () => data.activity(m)); b.state = a.state; b.activeSlot = a.activeSlot; b.at = Math.min(b.at, a.activeSlot);
      if (a.state !== "active" || a.activeSlot < b.last) ends(b, a.activeSlot + 1, a.state === "active" ? WHY.notRead : a.state === "unread" ? WHY.unreadMarket : WHY.windDown);
    }
    if (b.reused) { b.until = { slot: 0, reason: WHY.reused }; b.cuts = [b.until]; }
  }
  return [...proofs.values()];
}

/** units are contracts up to `slot` (for the row of a liquidation: apart from that one); null = yes, else why it is not known */
export const unitsRefused = (b: Proof | undefined, slot: number | null, event?: string): string | null => {
  if (!b || slot === null) return WHY.orphan;
  const x = b.cuts.find((c) => c.slot <= slot && (c.event === undefined || c.event !== event));
  return x ? (x.reason === WHY.adl ? WHY.units : x.reason) : null;
};
