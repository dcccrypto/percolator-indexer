/**
 * The contract of /lean/positions and /lean/fills as a property: whatever the sessions are and whatever the RPC does to the indexer, a figure that is not null equals an exact model of Core, and
 * `complete: true` means that nothing is missing. Random sessions (matcher trades in one and two markets, direct trades, takeovers, liquidations that cut a side, wind-downs with clears that no listing shows)
 * against random faults (transactions that cannot be fetched for a while or ever, answers that lack a part, listings and account reads from nodes behind, one empty answer, errors, restarts, a listing cut at
 * its start, a listing cut in the middle while the indexer was down, maker settings that change before a trade is read).
 * PROP_SEEDS=2000 for a longer run. The model knows what happened; the indexer only sees the RPC.
 */
import { describe, expect, it } from "vitest";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { MAGIC, RW_MARKET_SIZE, RW_PORTFOLIO_SIZE, RwLegOff, RwMktOff, RwPflOff, SIDE } from "../../src/lean/layout.js";
import { PropAmmOff, propAmmAnswer } from "../../src/lean/propAmm.js";
import { fillsOf, positionsOf } from "../../src/lean/positions.js";
import { encodeBase58 } from "../../src/lib/base58.js";

const key = (n: number) => { const b = new Uint8Array(32); b[0] = n; b[31] = n; return { bytes: b, b58: encodeBase58(b) }; };
type Key = ReturnType<typeof key>;
const core = key(100), dex = key(101), amm = key(120), ctx = key(121), ammOwner = key(123), launcher = key(77);
const MARKETS = [key(3), key(4)], [alice, bob, vic, maker] = [1, 6, 7, 8].map(key);
const PFL: { k: Key; owner: Key }[] = [{ k: key(2), owner: alice }, { k: key(12), owner: alice }, { k: key(5), owner: bob }, { k: key(9), owner: vic }, { k: key(10), owner: maker }], MAKER = PFL[4];
const nameOf = new Map<string, string>([...PFL.map((p, i) => [p.k.b58, ["alice1", "alice2", "bob", "vic", "maker"][i]] as const), ...MARKETS.map((m, i) => [m.b58, ["A", "B"][i]] as const)]);
const FEE_BPS = 10n, E6 = 1_000_000n;
const le = (...xs: (number | bigint)[]) => { const o: number[] = []; for (const x of xs) if (typeof x === "number") o.push(x); else { const b = new Uint8Array(8); new DataView(b.buffer).setBigUint64(0, x, true); o.push(...b); } return new Uint8Array(o); };
const abs = (x: bigint) => (x < 0n ? -x : x), min = (a: bigint, b: bigint) => (a < b ? a : b);
const floorDiv = (n: bigint, d: bigint) => (n < 0n && n % d !== 0n ? n / d - 1n : n / d), ceilDiv = (n: bigint, d: bigint) => (n + d - 1n) / d;

/** a position of the model: contracts (scaled by 2^20, so that cuts stay exact), the exact average entry num/den, units per contract, and whether its side was cut while it was held */
interface Pos { q: bigint; num: bigint; den: bigint; cut: boolean }
interface Row { sig: string; slot: number; pfl: string; market: string; /** false: the service may leave it out (seller, maker, taker of a takeover, a clear that another source did not show) */ listed: boolean; side: string; size: bigint; exact: boolean; price: bigint | null; realized: bigint | null; fee: bigint | null }
type Leg = { m: string; q: bigint };
interface Tx { sig: string; slot: number; accounts: string[]; data: Uint8Array; program: string; inner?: unknown[]; also: boolean }
const SCALE = 1n << 20n;

export class Sim {
  rnd: (n: number) => number;
  slot = 3; txs: Tx[] = []; acc = new Map<string, Uint8Array>(); mark = new Map<string, bigint>(); status = new Map<string, number>(); factor = new Map<string, bigint>();
  pos = new Map<string, Pos>(); rows: Row[] = [];
  /** by slot: the positions and the accounts after it */
  history: { slot: number; pos: Map<string, Pos>; acc: Map<string, Uint8Array> }[] = [];
  seq = 0n; spread = 0n; id = 0;
  // what the RPC does
  gone = new Set<string>(); partial = new Map<string, "inner" | "meta" | "keys">(); errors = 0; listTo = Infinity; readAt: number | null = null; pruned = -1; empty = new Set<string>(); noList = false; dexBehind = Infinity;
  clock = { t: 1.7e12 }; store = new LocalLeanStore(":memory:"); data: MarketData; ix: Indexer; log: string[] = [];

  constructor(seed: number) {
    let r = seed * 7919 + 13; this.rnd = (n) => { r = (r * 1103515245 + 12345) % 2147483648; return Math.floor((r / 2147483648) * n); };
    const c = new Uint8Array(272), v = new DataView(c.buffer); v.setUint32(0, MAGIC.MRET, true); c.set(ammOwner.bytes, PropAmmOff.owner); v.setBigUint64(PropAmmOff.maxFillQty, 1n << 40n, true); this.acc.set(ctx.b58, c);
    this.push([dex, key(98), key(97), key(96), key(95), key(94)], new Uint8Array([0, 0]), 1);
    for (const m of MARKETS) { const d = new Uint8Array(209), w = new DataView(d.buffer); d[0] = 2; w.setBigUint64(1, 1000n, true); w.setBigUint64(25, FEE_BPS, true); this.push([dex, m, key(50), key(51)], d, 1); this.mark.set(m.b58, 100n * E6); this.status.set(m.b58, 0); for (const s of ["long", "short"]) this.factor.set(m.b58 + s, 1n); }
    for (const p of PFL) this.push([dex, p.k, p.owner], le(5), 2);
    this.write(); this.keep(2);
    this.data = new MarketData(this.store.db, {}, [], () => this.clock.t, [ctx.b58]); this.ix = this.make();
  }
  make() { return new Indexer({ store: this.store, rpc: this.rpc, programs: programsFromJson({ core: core.b58, propAmm: amm.b58, dex: dex.b58, coreRules: "rewrite-v1" }), sources: [dex.b58, launcher.b58], pollMs: 1000, now: () => this.clock.t, market: { data: this.data, dex: dex.b58 } }); }
  push(accounts: Key[], data: Uint8Array, slot = this.slot, o: { program?: string; inner?: unknown[] } = {}) { const sig = `S${this.id++}`; this.txs.push({ sig, slot, accounts: accounts.map((k) => k.b58), data, program: o.program ?? core.b58, inner: o.inner, also: false }); return sig; }
  keep(slot: number) { if (this.history.at(-1)?.slot === slot) this.history.pop(); this.history.push({ slot, pos: new Map([...this.pos].map(([k, p]) => [k, { ...p }])), acc: new Map(this.acc) }); }
  at(slot: number) { return this.history.filter((h) => h.slot <= slot).at(-1); }

  // ---------------------------------------------------------------------------------------------- Core
  /** the accounts as Core leaves them: a leg holds UNITS (a cut takes contracts and leaves the units) */
  write() {
    for (const m of MARKETS) { const b = new Uint8Array(RW_MARKET_SIZE), v = new DataView(b.buffer); v.setUint32(0, MAGIC.MARKET, true); b.set(dex.bytes, RwMktOff.dex); v.setBigUint64(RwMktOff.tradeFeeBps, FEE_BPS, true); v.setBigUint64(RwMktOff.markPrice, this.mark.get(m.b58)!, true); b[RwMktOff.status] = this.status.get(m.b58)!; this.acc.set(m.b58, b); }
    for (const p of PFL) {
      const b = new Uint8Array(RW_PORTFOLIO_SIZE), v = new DataView(b.buffer); v.setUint32(0, MAGIC.PORTFOLIO, true); b.set(dex.bytes, RwPflOff.dex); b.set(p.owner.bytes, RwPflOff.owner); let i = 0;
      for (const m of MARKETS) { const x = this.pos.get(`${p.k.b58}|${m.b58}`); if (!x || x.q === 0n) continue; const a = RwPflOff.headerSize + i++ * 96; b[a + RwLegOff.active] = 1; b[a + RwLegOff.side] = x.q > 0n ? SIDE.LONG : SIDE.SHORT; b.set(m.bytes, a + RwLegOff.market); v.setBigUint64(a + RwLegOff.rawBasis, this.units(m.b58, x.q), true); }
      this.acc.set(p.k.b58, b);
    }
  }
  units(m: string, q: bigint) { return abs(q) * this.factor.get(m + (q > 0n ? "long" : "short"))! / SCALE; }
  /** one side of a fill: `d` contracts (signed, scaled) at `px`. Returns what it closed and realised. */
  apply(p: string, m: string, d: bigint, px: bigint): { closed: bigint; realized: bigint | null } {
    const k = `${p}|${m}`, x = this.pos.get(k) ?? { q: 0n, num: 0n, den: 1n, cut: false }; let out: { closed: bigint; realized: bigint | null };
    if (x.q === 0n || x.q > 0n === d > 0n) { const n = abs(x.q) + abs(d); x.num = x.num * abs(x.q) + px * abs(d) * x.den; x.den *= n; x.q += d; out = { closed: 0n, realized: x.cut ? null : 0n }; }
    else {
      const closed = min(abs(d), abs(x.q)), sign = x.q > 0n ? 1n : -1n; out = { closed, realized: x.cut ? null : floorDiv((px * x.den - x.num) * closed * sign, x.den * SCALE * E6) };
      if (abs(d) > abs(x.q)) this.pos.set(k, { q: x.q + d, num: px, den: 1n, cut: false }); else { x.q += d; }
      if (this.pos.get(k)?.q === 0n) this.pos.delete(k);
      return out;
    }
    let a = x.num, b = x.den; while (b) [a, b] = [b, a % b]; if (a) { x.num /= a; x.den /= a; }
    this.pos.set(k, x); return out;
  }
  row(sig: string, p: string, m: string, d: bigint, px: bigint, listed: boolean) {
    const { closed, realized } = this.apply(p, m, d, px), opened = abs(d) - closed, mark = this.mark.get(m)!;
    this.rows.push({ sig, slot: this.slot, pfl: p, market: m, listed, side: d > 0n ? "long" : "short", size: abs(d) / SCALE, exact: true, price: px, realized, fee: ceilDiv(ceilDiv(opened / SCALE * mark, E6) * FEE_BPS, 10_000n) });
  }
  matcher(p: (typeof PFL)[number], legs: Leg[]) {
    this.seq++; const req = new Uint8Array(16 + 48 * legs.length), r = new DataView(req.buffer); req[0] = 2; req[1] = legs.length; r.setBigUint64(8, this.seq, true);
    legs.forEach((l, i) => { const o = 16 + 48 * i; req[o] = l.q > 0n ? 1 : 0; r.setBigUint64(o + 16, abs(l.q), true); r.setBigUint64(o + 24, this.mark.get(l.m)!, true); r.setBigUint64(o + 32, 10_000n, true); });
    const c = Uint8Array.from(this.acc.get(ctx.b58)!); new DataView(c.buffer).setBigUint64(PropAmmOff.halfSpreadBps, this.spread, true); const after = propAmmAnswer(c, req)!; this.acc.set(ctx.b58, after);
    const row = (l: Leg, i: number) => le(...(legs.length > 1 ? [MARKETS.findIndex((m) => m.b58 === l.m) >= 0 ? i : 0] : [0]), l.q > 0n ? 1 : 0, abs(l.q), l.q > 0n ? 1n << 50n : 1n);
    const sig = this.push([dex, p.k, p.owner, MAKER.k, amm, ctx, key(122), ...legs.map((l) => MARKETS.find((m) => m.b58 === l.m)!)], new Uint8Array([23, ...legs.flatMap((l, i) => [...row(l, i)])]), this.slot, { inner: [{ programId: amm.b58, accounts: [ctx.b58], data: encodeBase58(req), stackHeight: 2 }] });
    legs.forEach((l, i) => { const px = new DataView(after.buffer).getBigUint64(PropAmmOff.quotesBase + 16 * i, true); this.row(sig, p.k.b58, l.m, l.q * SCALE, px, true); this.row(sig, MAKER.k.b58, l.m, -l.q * SCALE, px, false); });
  }
  direct(b: (typeof PFL)[number], s: (typeof PFL)[number], m: Key, q: bigint, px: bigint) { const sig = this.push([dex, b.k, s.k, b.owner, s.owner, m], le(11, 0, 0, q, px)); this.row(sig, b.k.b58, m.b58, q * SCALE, px, true); this.row(sig, s.k.b58, m.b58, -q * SCALE, px, false); }
  /** Op 15: at the mark, as many contracts as asked for and held; nobody is cut */
  takeover(v: (typeof PFL)[number], t: (typeof PFL)[number], m: Key, ask: bigint) {
    const x = this.pos.get(`${v.k.b58}|${m.b58}`)!, q = min(ask * SCALE, abs(x.q)), d = x.q > 0n ? q : -q, side = x.q > 0n ? "long" : "short", unitsOk = this.factor.get(m.b58 + side) === 1n;
    const sig = this.push([dex, v.k, t.k, t.owner, m], le(15, ask)), px = this.mark.get(m.b58)!; this.apply(v.k.b58, m.b58, -d, px);
    this.rows.push({ sig, slot: this.slot, pfl: v.k.b58, market: m.b58, listed: true, side, size: q / SCALE, exact: unitsOk, price: null, realized: null, fee: null });
    this.apply(t.k.b58, m.b58, d, px); this.rows.push({ sig, slot: this.slot, pfl: t.k.b58, market: m.b58, listed: false, side, size: q / SCALE, exact: unitsOk, price: null, realized: null, fee: null });
  }
  /** Op 12 in the markets named: the victim's legs there are closed whole, and the holders of the other side lose half of their contracts */
  liquidate(v: (typeof PFL)[number], ms: Key[]) {
    const sig = this.push([dex, v.k, ...ms], le(12));
    for (const m of ms) {
      const x = this.pos.get(`${v.k.b58}|${m.b58}`)!, side = x.q > 0n ? "long" : "short", other = x.q > 0n ? "short" : "long", f = this.factor.get(m.b58 + side)!;
      this.rows.push({ sig, slot: this.slot, pfl: v.k.b58, market: m.b58, listed: true, side, size: abs(x.q) / SCALE, exact: f === 1n, price: null, realized: null, fee: null }); this.pos.delete(`${v.k.b58}|${m.b58}`);
      for (const [k, y] of this.pos) if (k.endsWith(m.b58) && y.q !== 0n && y.q > 0n !== x.q > 0n) { y.q /= 2n; y.cut = true; }
      this.factor.set(m.b58 + other, this.factor.get(m.b58 + other)! * 2n);
    }
  }
  /** one transaction, or none when nothing fits */
  act() {
    const open = MARKETS.filter((m) => this.status.get(m.b58) === 0), of = <T>(l: T[]) => l[this.rnd(l.length)], held = PFL.slice(0, 4).flatMap((p) => open.filter((m) => (this.pos.get(`${p.k.b58}|${m.b58}`)?.q ?? 0n) !== 0n).map((m) => ({ p, m })));
    for (const m of MARKETS) if (this.rnd(4) === 0) this.mark.set(m.b58, this.mark.get(m.b58)! + BigInt(this.rnd(9) - 4) * 333_333n);
    const kind = this.rnd(100), q = () => BigInt(1 + this.rnd(3)) * 500_000n;
    /** mostly against what is held, so that positions are closed and opened again */
    const dir = (p: string, m: string) => { const x = this.pos.get(`${p}|${m}`)?.q ?? 0n; return x !== 0n && this.rnd(3) > 0 ? { sign: x > 0n ? -1n : 1n, size: this.rnd(2) && abs(x) % SCALE === 0n ? abs(x) / SCALE : q() } : { sign: this.rnd(2) ? 1n : -1n, size: q() }; };
    if (!open.length) return;
    if (kind < 50) { const p = PFL[this.rnd(4)], m = of(open), d = dir(p.k.b58, m.b58); this.log.push(`matcher ${nameOf.get(p.k.b58)}`); this.matcher(p, [{ m: m.b58, q: d.sign * d.size }]); }
    else if (kind < 60 && open.length === 2) { const p = PFL[this.rnd(4)]; this.log.push("two markets"); this.matcher(p, MARKETS.map((m) => { const d = dir(p.k.b58, m.b58); return { m: m.b58, q: d.sign * d.size }; })); }
    else if (kind < 72) { const p = PFL[this.rnd(4)], m = of(open), d = dir(p.k.b58, m.b58), o = this.rnd(3) ? MAKER : of(PFL.filter((x) => x !== p)); this.log.push("direct"); const px = this.mark.get(m.b58)! + BigInt(this.rnd(5)) * 100_001n; if (d.sign > 0n) this.direct(p, o, m, d.size, px); else this.direct(o, p, m, d.size, px); }
    else if (kind < 80) { this.spread = BigInt(this.rnd(4) * 25); this.log.push("settings"); const c = Uint8Array.from(this.acc.get(ctx.b58)!); new DataView(c.buffer).setBigUint64(PropAmmOff.halfSpreadBps, this.spread, true); this.acc.set(ctx.b58, c); this.push([ctx, ammOwner], le(1, 0, 0, 0, this.spread, 0n, 1n << 40n), this.slot, { program: amm.b58 }); }
    else if (kind < 87 && held.length) { const h = of(held), t = of(PFL.filter((x) => x !== h.p)); this.log.push("takeover"); this.takeover(h.p, t, h.m, q()); }
    else if (kind < 90 && held.length) { const h = of(held), ms = this.rnd(2) ? held.filter((x) => x.p === h.p).map((x) => x.m) : [h.m]; this.log.push("liquidate"); this.liquidate(h.p, ms); }
    else if (kind < 91) { const m = of(open); this.log.push("wind-down"); this.status.set(m.b58, 1); this.push([m], le(14)); }
    else return;
    // wind-down: anybody clears positions, and no listing of the Dex shows it
    for (const m of MARKETS) if (this.status.get(m.b58) === 1) for (const p of PFL) if (this.pos.has(`${p.k.b58}|${m.b58}`) && this.rnd(3) === 0) { const x = this.pos.get(`${p.k.b58}|${m.b58}`)!.q, sig = this.push([m, p.k], le(13)); this.rows.push({ sig, slot: this.slot, pfl: p.k.b58, market: m.b58, listed: false, side: x > 0n ? "short" : "long", size: abs(x) / SCALE, exact: this.factor.get(m.b58 + (x > 0n ? "long" : "short")) === 1n, price: null, realized: null, fee: null }); this.pos.delete(`${p.k.b58}|${m.b58}`); }
    if (this.rnd(5) === 0) this.txs.at(-1)!.also = true;
    this.write(); this.keep(this.slot); if (this.rnd(8)) this.slot += 1 + this.rnd(3);
  }

  // ---------------------------------------------------------------------------------------------- the RPC
  private rpc: RpcCall = async (m, p) => {
    if (this.errors > 0 && this.rnd(4) === 0) { this.errors--; throw new Error("503"); }
    const o = p[1] as { minContextSlot?: number; before?: string; limit: number }, tip = this.tip();
    if (m === "getSignaturesForAddress") {
      const a = p[0] as string, to = Math.min(this.listTo, a === dex.b58 ? this.dexBehind : Infinity); if (o.minContextSlot !== undefined && o.minContextSlot > Math.min(to, tip)) throw new Error("-32016 Minimum context slot has not been reached");
      if (this.noList) return [];
      let l = this.txs.filter((t) => (t.accounts.includes(a) || (t.also && a === launcher.b58)) && t.slot <= to && t.slot > this.pruned).reverse(); if (o.before) { const i = l.findIndex((t) => t.sig === o.before); l = i < 0 ? [] : l.slice(i + 1); }
      return l.slice(0, o.limit).map((t) => ({ signature: t.sig, slot: t.slot, err: null }));
    }
    if (m === "getTransaction") {
      const t = this.txs.find((x) => x.sig === p[0]); if (!t || this.gone.has(t.sig)) return null; const how = this.partial.get(t.sig);
      return { slot: t.slot, blockTime: 1_700_000_000 + t.slot, transaction: { message: { accountKeys: how === "keys" ? [{ pubkey: key(99).b58, signer: true }] : [{ pubkey: key(99).b58, signer: true }, ...t.accounts], instructions: how === "keys" ? [] : [{ programId: t.program, accounts: t.accounts, data: encodeBase58(t.data) }] } },
        ...(how === "meta" ? {} : { meta: { err: null, logMessages: null, ...(how === "inner" ? {} : { innerInstructions: t.inner ? [{ index: 0, instructions: t.inner }] : [] }) } }) };
    }
    const at = this.readAt ?? tip, from = this.readAt === null ? this.acc : this.at(this.readAt)?.acc ?? this.acc;
    return { context: { slot: at }, value: (p[0] as string[]).map((k) => { if (this.empty.delete(k)) return null; const a = from.get(k); return a ? { data: [Buffer.from(a).toString("base64"), "base64"], owner: core.b58 } : null; }) };
  };
  /** the newest confirmed slot: a slot that an answer named gets no transaction any more */
  tip() { return this.txs.at(-1)!.slot; }
  async run(n: number) { if (n > 0) this.slot = Math.max(this.slot, this.tip() + 1); for (let i = 0; i < n; i++) { this.clock.t += 1500; await this.ix.tick(); } this.data.flush(); }

  // ---------------------------------------------------------------------------------------------- faults
  readonly emptied = new Set<string>();
  fault() {
    const last = this.txs.at(-1)!, k = this.rnd(13);
    if (k === 0) this.gone.add(last.sig); else if (k === 1) this.gone.add(this.txs[this.rnd(this.txs.length)].sig); else if (k === 2) this.partial.set(last.sig, (["inner", "meta", "keys"] as const)[this.rnd(3)]);
    else if (k === 3) this.listTo = this.slot - this.rnd(6); else if (k === 4) this.readAt = Math.max(2, this.slot - 1 - this.rnd(8)); else if (k === 5) this.errors = 1 + this.rnd(6); else if (k === 6) this.ix = this.make(); else if (k === 7) this.noList = true;
    else if (k === 8) this.dexBehind = this.slot - this.rnd(6);
    else if (k === 9) { const a = [...MARKETS, ...PFL.map((p) => p.k)][this.rnd(7)].b58; if (!this.emptied.has(a)) { this.emptied.add(a); this.empty.add(a); } }
    else return "";
    return ["gone", "gone (any)", "partial", "listing behind", "read behind", "errors", "restart", "empty listing", "dex behind", "empty account"][k];
  }
  heal() { this.listTo = Infinity; this.readAt = null; this.errors = 0; this.noList = false; this.dexBehind = Infinity; this.partial.clear(); }

  // ---------------------------------------------------------------------------------------------- the property
  readonly count = { entries: 0, sizes: 0, realized: 0, fees: 0, complete: 0, completeFills: 0, liquidationSizes: 0, positions: 0, asked: 0 };
  check(): string[] {
    const bad: string[] = [], c = this.count, status = this.ix.status();
    for (const owner of [alice, bob, vic, maker]) {
      const mine = PFL.filter((p) => p.owner === owner).map((p) => p.k.b58), who = nameOf.get(mine[0])!, say = (s: string) => bad.push(`${who}: ${s}`);
      const r = positionsOf(this.store, this.data, owner.b58, status), f = fillsOf(this.store, owner.b58, undefined, 1000, status, this.data); c.asked++;
      c.positions += [...this.pos.keys()].filter((k) => mine.includes(k.split("|")[0])).length;
      for (const p of r.positions) {
        const id = `${nameOf.get(p.portfolio)}/${nameOf.get(p.market)}`; if (p.size === null && p.side === null && p.entryPriceE6 === null) { if (!p.reason) say(`${id} nothing, and no reason`); continue; }
        if (p.exactAt === null || (p.readSlot !== null && p.readSlot > p.exactAt)) { say(`${id} figures without the slot they are of`); continue; }
        const x = this.at(p.exactAt)?.pos.get(`${p.portfolio}|${p.market}`), side = !x || x.q === 0n ? null : x.q > 0n ? "long" : "short";
        if (p.side !== side) say(`${id} side ${p.side}, is ${side} at ${p.exactAt}`);
        if (p.size !== null) { c.sizes++; if (!x || BigInt(p.size) * SCALE !== abs(x.q)) say(`${id} size ${p.size}, is ${x ? Number(abs(x.q)) / Number(SCALE) : 0} at ${p.exactAt}`); }
        if (p.entryPriceE6 !== null) { c.entries++; if (!x || x.cut || BigInt(p.entryPriceE6) !== x.num / x.den || BigInt(p.entryExact!.num) * x.den !== x.num * BigInt(p.entryExact!.den) || p.size === null) say(`${id} entry ${p.entryPriceE6}, is ${x ? (x.cut ? "cut" : x.num / x.den) : "nothing"} at ${p.exactAt}`); }
        else if (!p.reason) say(`${id} no entry, and no reason`);
      }
      if (r.complete) {
        c.complete++;
        for (const [k, x] of this.at(r.throughSlot)?.pos ?? []) { const [p, m] = k.split("|"); if (mine.includes(p) && x.q !== 0n && !r.positions.some((y) => y.portfolio === p && y.market === m) && !this.history.some((h) => h.slot > r.throughSlot && !h.pos.has(k))) say(`complete, and ${nameOf.get(p)}/${nameOf.get(m)} of slot ${r.throughSlot} is not listed`); }
      } else if (!r.reason) say("positions not complete, and no reason");
      const listed = new Set<Row>();
      for (const x of f.fills) {
        const its = this.rows.filter((y) => y.sig === x.sig && y.market === x.market && mine.includes(y.pfl)), t = its.find((y) => y.listed) ?? its.find((y) => y.price === null); if (!t) { say(`fill ${x.sig} never happened`); continue; }
        listed.add(t); const id = `fill ${x.sig}`;
        if (x.portfolio !== t.pfl || x.side !== t.side || x.slot !== t.slot) say(`${id} says ${nameOf.get(x.portfolio ?? "")} ${x.side} slot ${x.slot}, is of ${nameOf.get(t.pfl)} ${t.side} slot ${t.slot}${t.listed ? "" : " (clear or taker)"}`);
        if (x.size !== null && (!t.exact || BigInt(x.size) !== t.size)) say(`${id} size ${x.size}, is ${t.size}${t.exact ? "" : " (cut before)"}`);
        if (x.size !== null && x.liquidation) c.liquidationSizes++;
        if (x.priceE6 !== null && (t.price === null || BigInt(x.priceE6) !== t.price)) say(`${id} price ${x.priceE6}, is ${t.price}`);
        if (x.realizedPnlAtoms !== null) { c.realized++; if (t.realized === null || BigInt(x.realizedPnlAtoms) !== t.realized) say(`${id} realised ${x.realizedPnlAtoms}, is ${t.realized}`); } else if (!x.realizedReason) say(`${id} no realised figure, and no reason`);
        if (x.feeTakerAtoms !== null) { c.fees++; if (t.fee === null || BigInt(x.feeTakerAtoms) !== t.fee) say(`${id} fee ${x.feeTakerAtoms}, is ${t.fee}`); }
      }
      if (f.complete) { c.completeFills++; for (const t of this.rows) if (t.slot <= f.throughSlot && mine.includes(t.pfl) && !listed.has(t)) say(`fills complete, and ${t.sig} of slot ${t.slot} is not in it`); }
    }
    return bad;
  }
}

const SEEDS = Number(process.env.PROP_SEEDS ?? 50), FROM = Number(process.env.PROP_FROM ?? 1);
describe("a figure that is not null is exact, and complete is complete", () => {
  /** how: none = no fault; faults = whatever the RPC does; start = the listing lacks the beginning; middle = the indexer was down for longer than the RPC keeps */
  const session = async (seed: number, how: "none" | "faults" | "start" | "middle", total: Sim["count"]) => {
    const s = new Sim(seed), cut = 4 + s.rnd(12); let fault = "";
    for (let i = 0; i < 24; i++) {
      for (let k = 1 + s.rnd(3); k > 0; k--) s.act();
      if (how === "start" && i < cut) { s.pruned = s.slot - 1; continue; }
      if (how === "middle" && i >= cut && i < cut + 4) { if (i === cut + 3) { s.pruned = s.slot - 1; s.slot++; if (s.rnd(2)) s.ix = s.make(); } continue; }
      if (how !== "none" && s.rnd(3) === 0) { fault = s.fault(); if (fault) s.log.push(`[${fault}]`); }
      await s.run(s.rnd(6)); const bad = s.check(); if (bad.length) return `seed ${seed} ${how} step ${i} slot ${s.slot} (${s.log.slice(-8).join(", ")}): ${bad[0]}`;
      if (s.rnd(3) === 0) s.heal(); if (s.rnd(4) === 0) s.gone.clear();
    }
    s.heal(); if (s.rnd(4)) s.gone.clear(); await s.run(80); const bad = s.check(); for (const k of Object.keys(total) as (keyof Sim["count"])[]) total[k] += s.count[k];
    return bad.length ? `seed ${seed} ${how} at the end (${s.log.slice(-8).join(", ")}): ${bad[0]}` : null;
  };
  it.each(["none", "faults", "start", "middle"] as const)("%s", async (how) => {
    const total: Sim["count"] = { entries: 0, sizes: 0, realized: 0, fees: 0, complete: 0, completeFills: 0, liquidationSizes: 0, positions: 0, asked: 0 }, bad: string[] = [];
    for (let seed = FROM; seed < FROM + SEEDS; seed++) { const x = await session(seed, how, total); if (x) bad.push(x); }
    console.log(how, JSON.stringify(total)); if (process.env.PROP_OUT) (await import("node:fs")).appendFileSync(process.env.PROP_OUT, `${how} ${JSON.stringify(total)}\n${bad.join("\n")}\n`);
    expect(bad).toEqual([]);
    // it says something at all
    if (how === "none" || how === "faults") for (const k of ["entries", "sizes", "realized", "fees", "complete", "completeFills", "liquidationSizes"] as const) expect(total[k], k).toBeGreaterThan(0);
  }, 600_000);
});
