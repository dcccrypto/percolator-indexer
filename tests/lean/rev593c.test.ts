/** Third review of #593: each case says what the chain holds and what the API must not say. Run: npx vitest run tests/lean/rev593c.test.ts --maxWorkers=2 */
import { describe, expect, it } from "vitest";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { MAGIC, RW_MARKET_SIZE, RW_PORTFOLIO_SIZE, RwLegOff, RwMktOff, RwPflOff, SIDE } from "../../src/lean/layout.js";
import { PropAmmOff, propAmmAnswer } from "../../src/lean/propAmm.js";
import { fillsOf, positionsOf } from "../../src/lean/positions.js";
import { encodeBase58 } from "../../src/lib/base58.js";
process.env.NETWORK ??= "devnet"; process.env.PROGRAM_ID ??= "11111111111111111111111111111111";
const key = (n: number) => { const b = new Uint8Array(32); b[0] = n; b[31] = n; return { bytes: b, b58: encodeBase58(b) }; };
const core = key(100), dex = key(101), amm = key(120), ctxk = key(121), ammOwner = key(123);
const alice = key(1), bob = key(6), vic = key(7), oth = key(8), PA = key(2), PB = key(5), PV = key(9), PO = key(10), A = key(3), B = key(4);
const M1 = 1_000_000n, usd = (n: number) => BigInt(n) * 1_000_000n, show = (l: string, x: unknown) => console.log(l, JSON.stringify(x));
const le = (...xs: (number | bigint)[]) => { const o: number[] = []; for (const x of xs) if (typeof x === "number") o.push(x); else { const b = new Uint8Array(8); new DataView(b.buffer).setBigUint64(0, x, true); o.push(...b); } return new Uint8Array(o); };
const mkt = (mark: bigint, o: { status?: number; fee?: bigint; oracleSlot?: bigint } = {}) => { const b = new Uint8Array(RW_MARKET_SIZE), v = new DataView(b.buffer); v.setUint32(0, MAGIC.MARKET, true); b.set(dex.bytes, RwMktOff.dex); v.setBigUint64(RwMktOff.tradeFeeBps, o.fee ?? 10n, true); v.setBigUint64(RwMktOff.markPrice, mark, true); v.setBigUint64(RwMktOff.lastOracleSlot, o.oracleSlot ?? 0n, true); b[RwMktOff.status] = o.status ?? 0; return b; };
const pfl = (owner: Uint8Array, legs: [Uint8Array, bigint][]) => { const b = new Uint8Array(RW_PORTFOLIO_SIZE), v = new DataView(b.buffer); v.setUint32(0, MAGIC.PORTFOLIO, true); b.set(dex.bytes, RwPflOff.dex); b.set(owner, RwPflOff.owner); legs.forEach(([m, q], i) => { const a = RwPflOff.headerSize + i * 96; b[a + RwLegOff.active] = 1; b[a + RwLegOff.side] = q > 0n ? SIDE.LONG : SIDE.SHORT; b.set(m, a + RwLegOff.market); v.setBigUint64(a + RwLegOff.rawBasis, q > 0n ? q : -q, true); }); return b; };
type Tx = { sig: string; slot: number; accounts: string[]; data: Uint8Array; inner?: any[]; program?: string };
function world() {
  const txs: Tx[] = [], acc = new Map<string, Uint8Array>();
  /** what the nodes of the RPC pool show: `listTo` / `readAt` = a node that is behind; `prunedTo` = signatures up to there are not listed any more */
  const w = { n: 0, slot: 0, listTo: Infinity, readAt: null as null | { slot: number; acc: Map<string, Uint8Array> }, prunedTo: -1 };
  const rpc: RpcCall = async (m, p) => {
    const seen = txs.slice(0, w.n);
    if (m === "getSignaturesForAddress") {
      const o = p[1] as any; if (o.minContextSlot !== undefined && o.minContextSlot > w.listTo) throw new Error("-32016 Minimum context slot has not been reached");
      let l = seen.filter((t) => t.accounts.includes(p[0] as string) && t.slot <= w.listTo && t.slot > w.prunedTo).reverse(); if (o.before) l = l.slice(l.findIndex((t) => t.sig === o.before) + 1);
      return l.slice(0, o.limit).map((t) => ({ signature: t.sig, slot: t.slot, err: null }));
    }
    if (m === "getTransaction") { const t = seen.find((x) => x.sig === p[0])!; return { slot: t.slot, blockTime: 1_700_000_000 + t.slot, transaction: { message: { accountKeys: [{ pubkey: key(99).b58, signer: true }, ...t.accounts], instructions: [{ programId: t.program ?? core.b58, accounts: t.accounts, data: encodeBase58(t.data) }] } }, meta: { err: null, logMessages: null, innerInstructions: t.inner ? [{ index: 0, instructions: t.inner }] : [] } }; }
    const from = w.readAt?.acc ?? acc, slot = w.readAt?.slot ?? w.slot;
    return { context: { slot }, value: (p[0] as string[]).map((k) => { const a = from.get(k); return a ? { data: [Buffer.from(a).toString("base64"), "base64"], owner: core.b58 } : null; }) };
  };
  const clock = { t: 1.7e12 }, store = new LocalLeanStore(":memory:"), programs = programsFromJson({ core: core.b58, propAmm: amm.b58, dex: dex.b58, coreRules: "rewrite-v1" });
  const data = new MarketData(store.db, {}, [], () => clock.t, [ctxk.b58]);
  const make = () => new Indexer({ store, rpc, programs, sources: [dex.b58], pollMs: 1000, now: () => clock.t, market: { data, dex: dex.b58 } });
  const x = { ix: make() };
  const run = async (n = 8) => { for (let i = 0; i < n; i++) { clock.t += 1500; await x.ix.tick(); } data.flush(); };
  let id = 0, seq = 0n; const cfg = { spread: 0n };
  const push = (t: Omit<Tx, "sig">) => { txs.push({ sig: `S${id}`, ...t }); return `S${id++}`; };
  const raw = (slot: number, accounts: string[], d: Uint8Array, program?: string) => push({ slot, accounts, data: d, program });
  const market = (m: string, slot: number, fee = 10n) => { const d = new Uint8Array(209), v = new DataView(d.buffer); d[0] = 2; v.setBigUint64(1, 1000n, true); v.setBigUint64(25, fee, true); return raw(slot, [dex.b58, m, key(50).b58, key(51).b58], d); };
  const trade = (slot: number, m: string, bp: string, bo: string, sp: string, so: string, q: bigint, px: bigint) => raw(slot, [dex.b58, bp, sp, bo, so, m], le(11, 0, 0, q, px));
  const settings = () => { const b = acc.get(ctxk.b58) ?? new Uint8Array(272), v = new DataView(b.buffer); v.setUint32(0, MAGIC.MRET, true); b.set(ammOwner.bytes, PropAmmOff.owner); v.setBigUint64(PropAmmOff.halfSpreadBps, cfg.spread, true); v.setBigUint64(PropAmmOff.maxFillQty, 1n << 40n, true); const c = Uint8Array.from(b); acc.set(ctxk.b58, c); return c; };
  /** UpdatePropAmm: signed by the owner; the number and the answers in the account stay (Matchers/Audit/PropAmm.lean) */
  const update = (slot: number, spread: bigint) => { cfg.spread = spread; settings(); return raw(slot, [ctxk.b58, ammOwner.b58], le(1, 0, 0, 0, spread, 0n, 1n << 40n), amm.b58); };
  /** Op 23 through the PropAMM, no limit; the exact price is what its account holds afterwards */
  const match = (slot: number, m: string, p: string, o: string, buys: boolean, q: bigint, mark: bigint) => {
    seq++; const req = new Uint8Array(64), r = new DataView(req.buffer); req[0] = 2; req[1] = 1; r.setBigUint64(8, seq, true); req[16] = buys ? 1 : 0; r.setBigUint64(32, q, true); r.setBigUint64(40, mark, true); r.setBigUint64(48, 10_000n, true);
    const ctx = propAmmAnswer(settings(), req)!; acc.set(ctxk.b58, ctx);
    push({ slot, accounts: [dex.b58, p, o, PO.b58, amm.b58, ctxk.b58, key(122).b58, m], data: le(23, 0, buys ? 1 : 0, q, buys ? 1n << 50n : 1n), inner: [{ programId: amm.b58, accounts: [ctxk.b58], data: encodeBase58(req), stackHeight: 2 }] });
    return { sig: `S${id - 1}`, px: new DataView(ctx.buffer).getBigUint64(PropAmmOff.quotesBase, true), ctx };
  };
  const all = () => { w.n = txs.length; w.slot = Math.max(...txs.map((t) => t.slot)) + 1; };
  const st = () => ({ slot: x.ix.lastSlot, complete: x.ix.complete() });
  market(A.b58, 1); market(B.b58, 1); for (const [p, o] of [[PA, alice], [PB, bob], [PV, vic], [PO, oth]]) raw(2, [dex.b58, p.b58, o.b58], le(5));
  settings(); acc.set(A.b58, mkt(usd(100))); acc.set(B.b58, mkt(usd(100)));
  return { w, acc, txs, store, data, x, make, run, raw, market, trade, match, update, all, st, pos: (o: string) => positionsOf(store, data, o, st()), fills: (o: string) => fillsOf(store, o, undefined, 99, st(), data) };
}
const step = async (w: ReturnType<typeof world>, n = 8) => { w.all(); await w.run(n); };

describe("rev593c", () => {
  it("C1 the matcher's settings change after a trade and before the indexer reads it: the trade is priced with the new settings", async () => {
    const w = world(); await step(w);
    const t = w.match(10, A.b58, PA.b58, alice.b58, true, M1, usd(100)); w.data.apply(ctxk.b58, { data: t.ctx, owner: amm.b58 }, 10); // the websocket: the trade's own write
    w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]]));
    w.update(12, 500n); w.data.apply(ctxk.b58, { data: w.acc.get(ctxk.b58)!, owner: amm.b58 }, 12); // and the update, which leaves the number as it is
    await step(w); const p = w.pos(alice.b58).positions[0]; show("C1", { chain: t.px.toString(), p });
    expect(t.px).toBe(usd(100)); expect([null, "100000000"]).toContain(p.entryPriceE6);
    expect([undefined, "100000000"]).toContain(w.fills(alice.b58).fills[0]?.priceE6);
  });
  it("C2 the same through a node whose listing is behind the node that gave the account", async () => {
    const w = world(); await step(w);
    const t = w.match(10, A.b58, PA.b58, alice.b58, true, M1, usd(100)); w.match(11, B.b58, PB.b58, bob.b58, true, M1, usd(100)); w.update(12, 500n);
    w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); w.w.listTo = 11; await step(w); w.w.listTo = Infinity; await w.run();
    const f = w.fills(alice.b58).fills.find((x) => x.sig === t.sig); show("C2", { f, p: w.pos(alice.b58).positions }); expect([undefined, "100000000"]).toContain(f?.priceE6);
  });
  it("C3 a portfolio read answered by a node behind the trade is kept as the state before the next Op 12: the ADL of the second market is lost", async () => {
    const w = world(); w.trade(10, A.b58, PV.b58, vic.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1]])); await step(w);
    w.w.readAt = { slot: 15, acc: new Map(w.acc) }; // the node that answers the account reads has not seen slot 20
    w.trade(20, B.b58, PA.b58, alice.b58, PV.b58, vic.b58, M1, usd(100)); w.acc.set(PA.b58, pfl(alice.bytes, [[B.bytes, M1]])); w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1], [B.bytes, -M1]])); await step(w);
    w.w.readAt = null; w.raw(30, [dex.b58, PV.b58, A.b58, B.b58], le(12)); w.acc.set(PV.b58, pfl(vic.bytes, [])); await step(w); // both closed: alice keeps 1.0 units, her contracts are cut
    show("C3", { ev: w.store.db.prepare("SELECT kind, slab_address=? isB FROM lean_events WHERE slot=30").all(B.b58), p: w.pos(alice.b58).positions });
    expect(w.pos(alice.b58).positions[0]).toMatchObject({ size: null, entryPriceE6: null });
  });
  it("C3b the same stale read makes the size of a takeover wrong", async () => {
    const w = world(); w.trade(10, A.b58, PV.b58, vic.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1]])); await step(w);
    w.w.readAt = { slot: 15, acc: new Map(w.acc) }; w.trade(20, A.b58, PV.b58, vic.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, 2n * M1]])); await step(w);
    w.w.readAt = null; w.raw(30, [dex.b58, PV.b58, PB.b58, bob.b58, A.b58], le(15, 2n * M1)); w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, 500_000n]])); await step(w); // 1.5 of 2.0 taken
    const f = w.fills(vic.b58); show("C3b", f.fills[0]); expect([undefined, "1500000"]).toContain(f.fills.find((x) => x.liquidation)?.size);
  });
  it("C4 the listing behind the account read: what the owner sold himself is booked as taken over", async () => {
    const w = world(); w.trade(10, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); await step(w);
    w.raw(20, [dex.b58, PA.b58, PB.b58, bob.b58, A.b58], le(15, M1)); w.match(21, A.b58, PA.b58, alice.b58, false, 600_000n, usd(120)); // asked for all, Core took 0.4 (Takeover.lean `taken`); she sold the other 0.6
    w.acc.set(PA.b58, pfl(alice.bytes, [])); w.w.listTo = 20; await step(w); const early = w.fills(alice.b58); w.w.listTo = Infinity; await w.run();
    show("C4", { early: { complete: early.complete, f: early.fills[0] }, late: w.fills(alice.b58).fills.slice(0, 2) });
    for (const f of [early, w.fills(alice.b58)]) expect([undefined, "400000"]).toContain(f.fills.find((x) => x.liquidation)?.size);
  });
  it("C5 the price of a takeover: the last sampled mark, not the mark of its slot", async () => {
    const w = world(); w.trade(10, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); await step(w);
    w.raw(20, [dex.b58, PA.b58, PB.b58, bob.b58, A.b58], le(15, 400_000n)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, 600_000n]])); // the mark was 90 from slot 18 to 24 (no sample in between), 95 since
    w.acc.set(A.b58, mkt(usd(95), { oracleSlot: 25n })); await step(w); const f = w.fills(alice.b58).fills[0]; show("C5", f); expect(f.liquidation).toBe(true); expect([null, "90000000"]).toContain(f.priceE6);
  });
  it("C6 a market address used again (CloseMarket, then CreateMarket with the same key): the old position lives on, the fee is the old one", async () => {
    const w = world(); w.match(10, A.b58, PA.b58, alice.b58, true, M1, usd(100)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); await step(w);
    w.acc.set(A.b58, mkt(usd(100), { status: 1 })); w.raw(300, [A.b58], le(14)); w.raw(301, [A.b58, PA.b58], le(13)); w.acc.set(PA.b58, pfl(alice.bytes, [])); await step(w, 20); expect(w.pos(alice.b58).positions[0].size).toBeNull();
    w.raw(302, [A.b58], le(16)); w.raw(303, [A.b58, key(51).b58], le(26)); w.acc.delete(A.b58); await step(w, 20); expect(w.pos(alice.b58).positions).toEqual([]);
    w.market(A.b58, 400, 50n); w.acc.set(A.b58, mkt(usd(200), { fee: 50n })); w.match(401, A.b58, PV.b58, vic.b58, true, M1, usd(200)); w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1]])); await step(w);
    const p = w.pos(alice.b58).positions, f = w.fills(vic.b58).fills[0]; show("C6", { p, fee: f.feeTakerAtoms });
    expect.soft(p.filter((x) => x.size !== null || x.entryPriceE6 !== null)).toEqual([]); expect.soft([null, "1000000"]).toContain(f.feeTakerAtoms); // 200 x 50 bps
  });
  it("C7 an old store whose liquidations the RPC does not list any more: the re-read is called done, the lost ADL stays lost", async () => {
    const w = world(); w.trade(10, B.b58, PA.b58, alice.b58, PV.b58, vic.b58, M1, usd(100)); w.trade(11, A.b58, PV.b58, vic.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1], [B.bytes, -M1]])); w.acc.set(PA.b58, pfl(alice.bytes, [[B.bytes, M1]])); await step(w);
    w.raw(30, [dex.b58, PV.b58, A.b58, B.b58], le(12)); w.acc.set(PV.b58, pfl(vic.bytes, [])); await step(w); w.raw(5000, [dex.b58, PO.b58, oth.b58], le(6, 1n)); await step(w);
    // what the decoder of 18e0591 left: a row for A, nothing for B
    w.store.db.exec("DELETE FROM meta WHERE k='liquidation_scope_v3'"); w.store.db.prepare("DELETE FROM trades WHERE is_liquidation=1 AND slab_address=?").run(B.b58); w.store.db.prepare("DELETE FROM lean_events WHERE kind='liquidation' AND slab_address=?").run(B.b58);
    w.w.prunedTo = 100; w.x.ix = w.make(); expect(w.st().complete).toBe(false); await w.run(12);
    const p = w.pos(alice.b58); show("C7", { complete: p.complete, v3: w.store.getMeta("liquidation_scope_v3"), p: p.positions }); expect(p.complete && p.positions[0].size !== null).toBe(false);
  });
});

/** Honest RPC, uncut market: random sessions of one wallet against an independent exact model (Core's rules by hand). Every figure that is not null has to be the model's. */
describe("rev593c, random sessions", () => {
  it("F1 size, side, entry, realised profit, fee and takeover size", async () => {
    const RUNS = Number(process.env.FUZZ ?? 60), gcd = (a: bigint, b: bigint): bigint => (b ? gcd(b, a % b) : a), fl = (n: bigint, d: bigint) => (n % d !== 0n && n < 0n !== d < 0n ? n / d - 1n : n / d);
    const cover = { entry: 0, entryNull: 0, real: 0, realNull: 0, fee: 0, takeover: 0 }, bad: string[] = [];
    for (let seed = 1; seed <= RUNS; seed++) {
      let r = seed * 7919; const rnd = (n: number) => { r = (r * 1103515245 + 12345) % 2147483648; return Math.floor((r / 2147483648) * n); };
      const w = world(); await step(w); let slot = 10;
      const mk = [A, B], pos = [0n, 0n], num = [0n, 0n], den = [1n, 1n], truth = new Map<string, { real?: string; px?: string; fee?: string; size?: string }>(); // the average entry is num / den
      const book = (i: number, d: bigint, px: bigint) => { const p = pos[i], held = p < 0n ? -p : p, q = d < 0n ? -d : d; let real = 0n, closed = 0n;
        if (p !== 0n && p > 0n !== d > 0n) { closed = q < held ? q : held; real = fl((px * den[i] - num[i]) * closed * (p > 0n ? 1n : -1n), den[i] * M1); if (q > held) { num[i] = px; den[i] = 1n; } }
        else { const n = num[i] * held + px * q * den[i], e = den[i] * (held + q), g = gcd(n, e); num[i] = n / g; den[i] = e / g; }
        pos[i] += d; return { real, open: q - closed }; };
      const marks = [usd(100), usd(100)], put = () => w.acc.set(PA.b58, pfl(alice.bytes, mk.map((m, i) => [m.bytes, pos[i]] as [Uint8Array, bigint]).filter((x) => x[1] !== 0n)));
      for (let k = 0; k < 14; k++) {
        const i = rnd(4) ? 0 : 1, what = rnd(20), q = BigInt(1 + rnd(3)) * (rnd(2) ? 333_333n : 500_000n); if (rnd(6)) slot += 1 + rnd(5); marks[i] = 60_000_001n + BigInt(rnd(80_000_000));
        if (what < 12) { const buys = rnd(2) === 0, t = w.match(slot, mk[i].b58, PA.b58, alice.b58, buys, q, marks[i]), x = book(i, buys ? q : -q, t.px), v = (x.open * marks[i] + M1 - 1n) / M1; truth.set(t.sig, { real: x.real.toString(), px: t.px.toString(), size: q.toString(), fee: ((v * 10n + 9999n) / 10000n).toString() }); }
        else if (what < 17) { const px = marks[i] - 7n, s = w.trade(slot, mk[i].b58, PA.b58, alice.b58, PO.b58, oth.b58, q, px), x = book(i, q, px); truth.set(s, { real: x.real.toString(), px: px.toString(), size: q.toString(), fee: x.open === 0n ? "0" : undefined }); }
        else if (what < 19 && pos[i] !== 0n) { const held = pos[i] < 0n ? -pos[i] : pos[i], took = rnd(2) ? held : held / 3n + 1n; const s = w.raw(slot, [dex.b58, PA.b58, PB.b58, bob.b58, mk[i].b58], le(15, rnd(2) ? took : held)); pos[i] -= pos[i] > 0n ? took : -took; truth.set(s, { size: took.toString() }); }
        else if (what === 19 && k > 8) { w.trade(slot, mk[i].b58, PO.b58, oth.b58, PA.b58, alice.b58, q, marks[i]); book(i, -q, marks[i]); }
        w.acc.set(mk[i].b58, mkt(marks[i], { oracleSlot: BigInt(slot) })); put();
        if (rnd(4) === 0) continue; // several transactions in one pass
        await step(w, 3);
        const ps = w.pos(alice.b58), fs = w.fills(alice.b58), say = (x: string) => bad.push(`seed ${seed} step ${k}: ${x}`);
        for (const [j, m] of mk.entries()) { const p = ps.positions.find((y) => y.market === m.b58); if (!p) { if (pos[j] !== 0n) say(`dropped ${pos[j]}`); continue; }
          if (p.size !== null && (p.side === "long" ? BigInt(p.size) : -BigInt(p.size)) !== pos[j]) say(`size ${p.side} ${p.size} chain ${pos[j]}`);
          if (p.entryPriceE6 === null) cover.entryNull++; else { cover.entry++; if (p.entryPriceE6 !== (num[j] / den[j]).toString() || p.entryRounded !== (num[j] % den[j] !== 0n)) say(`entry ${p.entryPriceE6} model ${num[j]}/${den[j]}`); } }
        for (const f of fs.fills) { const t = truth.get(f.sig); if (!t) { say(`unknown fill ${f.sig}`); continue; }
          if (f.size !== null && f.size !== t.size) say(`fill size ${f.size} model ${t.size} liq ${f.liquidation}`); if (f.liquidation) { cover.takeover++; continue; }
          if (f.priceE6 !== null && f.priceE6 !== t.px) say(`price ${f.priceE6} model ${t.px}`);
          if (f.realizedPnlAtoms === null) cover.realNull++; else { cover.real++; if (f.realizedPnlAtoms !== t.real) say(`real ${f.realizedPnlAtoms} model ${t.real}`); }
          if (f.feeTakerAtoms !== null) { cover.fee++; if (f.feeTakerAtoms !== t.fee) say(`fee ${f.feeTakerAtoms} model ${t.fee}`); } }
        if (fs.complete) for (const s of truth.keys()) if (!fs.fills.some((f) => f.sig === s)) say(`complete, but ${s} is not listed`);
      }
    }
    show("F1", { cover, bad: bad.length, first: bad.slice(0, 12) }); expect(bad).toEqual([]); expect(cover.entry).toBeGreaterThan(100); expect(cover.real).toBeGreaterThan(100);
  }, 600_000);
});
