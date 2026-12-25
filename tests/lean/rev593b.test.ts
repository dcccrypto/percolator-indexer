import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { CtxOff, MAGIC, RW_MARKET_SIZE, RW_PORTFOLIO_SIZE, RwLegOff, RwMktOff, RwPflOff, SIDE, readRwPortfolio } from "../../src/lean/layout.js";
import { fillsOf, positionsOf } from "../../src/lean/positions.js";
import { encodeBase58 } from "../../src/lib/base58.js";
process.env.NETWORK ??= "devnet"; process.env.PROGRAM_ID ??= "11111111111111111111111111111111";
const key = (n: number) => { const b = new Uint8Array(32); b[0] = n; b[31] = n; return { bytes: b, b58: encodeBase58(b) }; };
const core = key(100), dex = key(101), alice = key(1), bob = key(6), vic = key(7), oth = key(8), PA = key(2), PB = key(5), PV = key(9), PO = key(10), A = key(3), B = key(4);
const show = (l: string, x: unknown) => console.log(l, JSON.stringify(x));
const le = (...xs: (number | bigint)[]) => { const out: number[] = []; for (const x of xs) if (typeof x === "number") out.push(x); else { const b = new Uint8Array(8); new DataView(b.buffer).setBigUint64(0, x, true); out.push(...b); } return new Uint8Array(out); };
const mkt = (mark: bigint, status = 0) => { const b = new Uint8Array(RW_MARKET_SIZE), v = new DataView(b.buffer); v.setUint32(0, MAGIC.MARKET, true); b.set(dex.bytes, RwMktOff.dex); v.setBigUint64(RwMktOff.tradeFeeBps, 10n, true); v.setBigUint64(RwMktOff.imBps, 1000n, true); v.setBigUint64(RwMktOff.markPrice, mark, true); b[RwMktOff.status] = status; return b; };
const pfl = (owner: Uint8Array, legs: [Uint8Array, bigint][]) => { const b = new Uint8Array(RW_PORTFOLIO_SIZE), v = new DataView(b.buffer); v.setUint32(0, MAGIC.PORTFOLIO, true); b.set(dex.bytes, RwPflOff.dex); b.set(owner, RwPflOff.owner); legs.forEach(([m, q], i) => { const a = RwPflOff.headerSize + i * 96; b[a + RwLegOff.active] = 1; b[a + RwLegOff.side] = q > 0n ? SIDE.LONG : SIDE.SHORT; b.set(m, a + RwLegOff.market); v.setBigUint64(a + RwLegOff.rawBasis, q > 0n ? q : -q, true); }); return b; };
type Tx = { sig: string; slot: number; accounts: string[]; data: Uint8Array; inner?: any[] };
function world() {
  const txs: Tx[] = [], acc = new Map<string, Uint8Array>(), w = { txs, acc, n: 0, slot: 0, calls: 0 };
  const rpc: RpcCall = async (m, p) => {
    const seen = txs.slice(0, w.n);
    if (m === "getSignaturesForAddress") return seen.filter((t) => t.accounts.includes(p[0] as string)).reverse().slice(0, (p[1] as any).limit).map((t) => ({ signature: t.sig, slot: t.slot, err: null }));
    if (m === "getTransaction") { const t = seen.find((x) => x.sig === p[0])!; return { slot: t.slot, blockTime: 1_700_000_000 + t.slot, transaction: { message: { accountKeys: [{ pubkey: key(99).b58, signer: true }, ...t.accounts], instructions: [{ programId: core.b58, accounts: t.accounts, data: encodeBase58(t.data) }] } }, meta: { err: null, logMessages: null, innerInstructions: t.inner ? [{ index: 0, instructions: t.inner }] : [] } }; }
    return { context: { slot: w.slot }, value: (p[0] as string[]).map((k) => { const a = acc.get(k); return a ? { data: [Buffer.from(a).toString("base64"), "base64"], owner: core.b58 } : null; }) };
  };
  const clock = { t: 1.7e12 }, store = new LocalLeanStore(":memory:"), data = new MarketData(store.db, {}, [], () => clock.t);
  const ix = new Indexer({ store, rpc, programs: programsFromJson({ core: core.b58, dex: dex.b58, coreRules: "rewrite-v1" }), sources: [dex.b58], pollMs: 1000, now: () => clock.t, market: { data, dex: dex.b58 } });
  const run = async (n = 8) => { for (let i = 0; i < n; i++) { clock.t += 1500; await ix.tick(); } data.flush(); };
  let id = 0;
  const open = (p: string, o: string, slot: number) => txs.push({ sig: `S${id++}`, slot, accounts: [dex.b58, p, o], data: le(5) });
  const market = (m: string, slot: number) => txs.push({ sig: `S${id++}`, slot, accounts: [dex.b58, m, key(50).b58, key(51).b58], data: (() => { const d = new Uint8Array(209); d[0] = 2; new DataView(d.buffer).setBigUint64(1, 1000n, true); new DataView(d.buffer).setBigUint64(25, 10n, true); return d; })() });
  const trade = (slot: number, m: string, bp: string, bo: string, sp: string, so: string, q: bigint, px: bigint) => { txs.push({ sig: `S${id}`, slot, accounts: [dex.b58, bp, sp, bo, so, m], data: le(11, 0, 0, q, px) }); return `S${id++}`; };
  const raw = (slot: number, accounts: string[], data: Uint8Array) => { txs.push({ sig: `S${id}`, slot, accounts, data }); return `S${id++}`; };
  let seq = 0n;
  /** Op 23, one market: the taker buys or sells `q` at `px`, the mark is `mark` */
  const match = (slot: number, m: string, p: string, o: string, buys: boolean, q: bigint, px: bigint, mark: bigint) => {
    seq++; const ctx = new Uint8Array(200), v = new DataView(ctx.buffer); v.setUint32(0, MAGIC.MRET, true); v.setBigUint64(CtxOff.seq, seq, true); v.setBigUint64(CtxOff.quotesBase, px, true); v.setBigUint64(CtxOff.quotesBase + 8, q, true); acc.set(ctxk.b58, ctx);
    const req = new Uint8Array(64), r = new DataView(req.buffer); req[0] = 2; req[1] = 1; r.setBigUint64(8, seq, true); req[16] = buys ? 1 : 0; r.setBigUint64(32, q, true); r.setBigUint64(40, mark, true); acc.set(m, mkt(mark));
    txs.push({ sig: `S${id}`, slot, accounts: [dex.b58, p, o, PO.b58, mret.b58, ctxk.b58, key(122).b58, m], data: le(23, 0, buys ? 1 : 0, q, px), inner: [{ programId: mret.b58, accounts: [ctxk.b58], data: encodeBase58(req), stackHeight: 2 }] }); return `S${id++}`;
  };
  const all = () => { w.n = txs.length; w.slot = Math.max(...txs.map((t) => t.slot)) + 1; };
  const st = () => ix.status();
  raw(1, [dex, key(98), key(97), key(96), key(95), key(94)].map((k) => k.b58), new Uint8Array([0, 0])); // the Dex itself: the listing is whole from the start
  market(A.b58, 1); market(B.b58, 1); open(PA.b58, alice.b58, 2); open(PB.b58, bob.b58, 2); open(PV.b58, vic.b58, 2); open(PO.b58, oth.b58, 2);
  acc.set(A.b58, mkt(100_000_000n)); acc.set(B.b58, mkt(100_000_000n));
  return { ...w, w, store, data, ix, run, trade, match, raw, all, st };
}
const mret = key(120), ctxk = key(121), M1 = 1_000_000n, usd = (n: number) => BigInt(n) * 1_000_000n;

/** the target is 100 ms; a shared machine under load gets more room (the old code took 1190) */
const PERF_MS = Number(process.env.PERF_MS ?? 300);
describe("rev593b", () => {
  it("N1 one Op 12 closes the victim's legs in two markets, only one is recorded: the ADL of the other is unknown to the fold", async () => {
    const w = world();
    // alice is long 1.0 in B against vic (vic the Op 11 SELLER); vic is long 1.0 in A
    w.trade(10, B.b58, PA.b58, alice.b58, PV.b58, vic.b58, M1, usd(100));
    w.trade(11, A.b58, PV.b58, vic.b58, PO.b58, oth.b58, M1, usd(100));
    // Core closes both of vic's legs, no buffer covers: alice keeps 1.0 units, her contracts are cut
    w.raw(12, [dex.b58, PV.b58, A.b58, B.b58], le(12));
    w.w.acc.set(PV.b58, pfl(vic.bytes, [])); w.w.acc.set(PA.b58, pfl(alice.bytes, [[B.bytes, M1]])); w.w.acc.set(PO.b58, pfl(oth.bytes, [[A.bytes, -M1]]));
    w.all(); (w.w as any); await w.run();
    show("N1 events", w.store.db.prepare("SELECT kind,slab_address=? isB,json_extract(row,'$.detail.op') op FROM lean_events WHERE slot=12").all(B.b58));
    const p = positionsOf(w.store, w.data, alice.b58, w.st()); show("N1", p);
    expect(p.positions[0]).toMatchObject({ proof: "unknown", size: null, entryPriceE6: null });
    // every market of the call whose outcome is not known has a marker of its own (the writers keep one row per key)
    expect(w.store.db.prepare("SELECT slab_address m FROM lean_events WHERE kind='unresolved_fill' AND slot=12").all().map((x: any) => x.m).sort()).toEqual([A.b58, B.b58].sort());
  });
  it("N2 part of a position is taken over, the owner closes the rest himself before the indexer reads: the takeover row says it was all", async () => {
    const w = world();
    w.trade(10, A.b58, PA.b58, alice.b58, PB.b58, bob.b58, M1, usd(100));
    w.raw(11, [dex.b58, PA.b58, PO.b58, oth.b58, A.b58], le(15, 400_000n)); // 0.4 of 1.0 asked for
    // alice sells the other 0.6 at 120 through a matcher/RC in reality; here as buyer-row side: use a row written like the taker's
    w.w.acc.set(PA.b58, pfl(alice.bytes, []));
    w.all(); await w.run();
    const rows = w.store.db.prepare("SELECT size,is_liquidation l FROM trades WHERE trader=? ORDER BY created_at").all(alice.b58); show("N2 rows", rows);
    expect((rows[1] as any)?.size ?? "none").not.toBe("1000000");
  });
  it("N3 Op 13 names no dex: with the default sources a cleared position stays open and chain-matched", async () => {
    const w = world();
    w.trade(10, A.b58, PA.b58, alice.b58, PB.b58, bob.b58, M1, usd(100)); w.w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]]));
    w.all(); await w.run(); expect(positionsOf(w.store, w.data, alice.b58, w.st()).positions[0]).toMatchObject({ size: "1000000", entryPriceE6: "100000000", source: "stored-read", readSlot: 11, readAgeMs: expect.any(Number) });
    w.w.acc.set(A.b58, mkt(100_000_000n, 1)); // what Op 14 does to the market
    w.raw(300, [A.b58], le(14)); w.raw(301, [A.b58, PA.b58], le(13)); w.w.acc.set(PA.b58, pfl(alice.bytes, []));
    w.all(); await w.run(100);
    const p = positionsOf(w.store, w.data, alice.b58, w.st()); show("N3", { complete: p.complete, p: p.positions });
    // the label is gone, so the case asks for the figures: the clear is not listed, but the market is known not to be active
    for (const x of p.positions) { expect(x).toMatchObject({ size: null, side: null, entryPriceE6: null, source: null, readSlot: null }); expect(x.reason).toMatch(/winding down/); }
    const f = fillsOf(w.store, alice.b58, undefined, 9, w.st(), w.data); expect(f.complete).toBe(false); expect(f.reason).toMatch(/winding down/);
    w.w.acc.set(A.b58, mkt(100_000_000n, 2)); await w.run(20); expect(positionsOf(w.store, w.data, alice.b58, w.st()).positions).toEqual([]); // resolved: Core lets nobody hold a position there
  });
  it("N4 a database from before the re-read: its unresolved fills are deleted and not read again, complete() is true", async () => {
    const w = world(); const s = w.store;
    // history: an unreadable old fill of alice under > 100 newer signatures
    w.trade(10, A.b58, PA.b58, alice.b58, PB.b58, bob.b58, M1, usd(100)); const bad = w.trade(11, A.b58, PA.b58, alice.b58, PB.b58, bob.b58, M1, 0n); // price 0 = at mark: unreadable
    for (let i = 0; i < 150; i++) w.trade(12 + i, B.b58, PO.b58, oth.b58, PB.b58, bob.b58, 1n, usd(100));
    w.w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, 2n * M1]]));
    w.all(); await w.run(); show("N4 before", positionsOf(s, null, alice.b58, w.st()).positions.map((p) => [p.proof, p.entryPriceE6]));
    s.db.exec("DELETE FROM meta WHERE k='winddown_close_v2'"); // what such a database looks like
    const clock = { t: 1.8e12 }, ix = new Indexer({ store: s, rpc: (w.ix as any).o.rpc, programs: (w.ix as any).o.programs, sources: [dex.b58], pollMs: 1000, now: () => clock.t, market: { data: w.data, dex: dex.b58 } });
    for (let i = 0; i < 5; i++) { clock.t += 1500; await ix.tick(); }
    const r = positionsOf(s, null, alice.b58, ix.status()); show("N4 after", { complete: ix.complete(), seen: s.seen(bad), r: r.positions.map((p) => [p.proof, p.size, p.entryPriceE6]) });
    expect(ix.complete() && r.positions[0].entryPriceE6 !== null).toBe(false);
  });
  it("N5 a normal session, end to end", async () => {
    const w = world(), P = (q: bigint) => w.w.acc.set(PA.b58, pfl(alice.bytes, q ? [[A.bytes, q]] : []));
    const step = async () => { w.all(); await w.run(6); };
    w.trade(10, A.b58, PA.b58, alice.b58, PB.b58, bob.b58, M1, usd(100)); P(M1); await step();
    w.trade(20, A.b58, PA.b58, alice.b58, PB.b58, bob.b58, 2n * M1, usd(103)); P(3n * M1); await step();
    const p = positionsOf(w.store, w.data, alice.b58, w.st()).positions; show("N5", p); expect(p[0]).toMatchObject({ size: "3000000", entryPriceE6: "102000000", source: "stored-read", readSlot: 21 });
    show("N5 fills", fillsOf(w.store, alice.b58, undefined, 9, w.st(), w.data).fills);
    show("N5 seller", positionsOf(w.store, w.data, bob.b58, w.st()).positions.map((x) => [x.proof, x.reason]));
  });
});

describe("rev593b, more", () => {
  it("N7 a normal session with the matcher: open, add, partial close at a loss, turn round, close; against Core's own settlement by hand", async () => {
    const w = world(); let pos = 0n; const sig: string[] = [];
    const go = async (slot: number, buys: boolean, q: bigint, px: bigint) => { sig.push(w.match(slot, A.b58, PA.b58, alice.b58, buys, q, px, px)); pos += buys ? q : -q; w.w.acc.set(PA.b58, pfl(alice.bytes, pos ? [[A.bytes, pos]] : [])); w.all(); await w.run(4); };
    await go(10, true, M1, usd(100)); await go(20, true, 2n * M1, usd(103));
    const p1 = positionsOf(w.store, w.data, alice.b58, w.st()).positions[0]; expect(p1).toMatchObject({ size: "3000000", entryPriceE6: "102000000", source: "stored-read", readSlot: 21 });
    await go(30, false, 1_500_000n, usd(99)); await go(40, false, 3n * M1, usd(110));
    const p2 = positionsOf(w.store, w.data, alice.b58, w.st()).positions[0]; show("N7 after the turn", p2); expect(p2).toMatchObject({ side: "short", size: "1500000", entryPriceE6: "110000000", source: "stored-read", readSlot: 41 });
    await go(50, true, 1_500_000n, 107_333_333n);
    const f = fillsOf(w.store, alice.b58, undefined, 9, w.st(), w.data).fills.reverse(); show("N7", f.map((x) => [x.sig, x.realizedPnlAtoms, x.realizedRounded, x.realizedReason, x.feeAtoms, x.feeTakerAtoms, x.feeReason]));
    // by hand: 0, 0, 1.5*(99-102) = -4.5, 1.5*(110-102) = +12, 1.5*(110-107.333333) = +4.0000005 -> 4000000 (down)
    expect(f.map((x) => x.realizedPnlAtoms)).toEqual(["0", "0", "-4500000", "12000000", "4000000"]);
    // Core settles the whole position at each mark: +3 -12 +16.5 +4.0000005 = 11.5
    expect(3_000_000n - 12_000_000n + 16_500_000n + 4_000_000n).toBe(-4_500_000n + 12_000_000n + 4_000_000n);
    expect(positionsOf(w.store, w.data, alice.b58, w.st()).positions).toEqual([]);
    // Core's fee is known from the rule alone (10 bps at the mark on what is opened): 100000, 206000, 0, 165000, 0
    expect(f.map((x) => x.feeTakerAtoms)).toEqual(["100000", "206000", "0", "165000", "0"]);
  });
  it("N8 the oversized takeover row makes a closing sell look like an opening one: realised 0", async () => {
    const w = world();
    w.match(10, A.b58, PA.b58, alice.b58, true, M1, usd(100), usd(100)); w.w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); w.all(); await w.run(4);
    w.raw(20, [dex.b58, PA.b58, PO.b58, oth.b58, A.b58], le(15, 400_000n)); const s = w.match(21, A.b58, PA.b58, alice.b58, false, 600_000n, usd(120), usd(120));
    w.w.acc.set(PA.b58, pfl(alice.bytes, [])); w.all(); await w.run(4);
    const get = (d: any) => fillsOf(w.store, alice.b58, undefined, 9, w.st(), d).fills.map((x) => [x.sig, x.liquidation, x.size, x.realizedPnlAtoms, x.realizedReason]);
    show("N8 with the chain read", get(w.data)); w.data.forgetSnapshot(PA.b58); show("N8 without", get(w.data));
    for (const x of [get(w.data).find((y) => y[0] === s)!]) { expect(x[3]).toBeNull(); expect(x[4]).toMatch(/could not be read/); }
  });
  it("N9 the seller's own fills are missing from /lean/fills with complete: true", async () => {
    const w = world(); w.trade(10, A.b58, PA.b58, alice.b58, PB.b58, bob.b58, M1, usd(100)); w.all(); await w.run(4);
    const f = fillsOf(w.store, bob.b58, undefined, 9, w.st(), w.data); show("N9", f); expect(f.fills.length === 0 && f.complete).toBe(false); expect(f.reason).toMatch(/seller or the maker/);
    expect(fillsOf(w.store, alice.b58, undefined, 9, w.st(), w.data)).toMatchObject({ complete: true, reason: null });
  });
  it("N10 cost of one request: medians of 5", async () => {
    const T = (sig: string, i: number) => ({ tx_signature: sig, leg_index: 0, slab_address: i % 4 < 2 ? A.b58 : B.b58, trader: alice.b58, side: i % 2 ? "short" : "long", size: "1000", price: 100 + (i % 7) / 1e3, fee: 0, is_liquidation: false, created_at: new Date(1.7e12 + i * 400).toISOString() }) as never;
    const E = (sig: string, i: number, kind: string, o: any, detail: any) => ({ signature: sig, ix_index: 0, inner_index: 1e6, kind, slab_address: i % 4 < 2 ? A.b58 : B.b58, actor: alice.b58, subject: PA.b58, amount: "1", slot: i + 1, block_time: null, detail, ...o }) as never;
    const med = (f: () => void) => { const a = [0, 1, 2, 3, 4].map(() => { const t = performance.now(); f(); return performance.now() - t; }).sort((x, y) => x - y); return Math.round(a[2] * 10) / 10; };
    const ok = { slot: 1, complete: true };
    for (const [name, pfls, bad] of [["100k fills, 1 portfolio", 1, 0], ["100k fills, 50 portfolios", 50, 0], ["100k fills, 50 portfolios, 5k liquidations + 5k unread", 50, 5000]] as const) {
      const store = new LocalLeanStore(":memory:"), d = store.deps(); store.db.exec("BEGIN");
      const pf = (i: number) => (pfls === 1 ? PA.b58 : key(130 + (i >> 2) % pfls).b58);
      for (let i = 0; i < 100_000; i++) { await d.insertTradeRows([T(`s${i}`, i)]); store.markSeen(`s${i}`, i + 1); await d.insertLeanEvents([E(`s${i}`, i, "fill", { subject: pf(i) }, { fill_ordinal: 0, fee_atoms: null, taker_portfolio: pf(i), lp_portfolio: PO.b58, matcher_program: mret.b58 })]); }
      for (let i = 0; i < bad; i++) await d.insertLeanEvents([E(`l${i}`, i, "liquidation", { subject: PB.b58, actor: bob.b58, slot: 200_000 + i }, { mode: "takeover", takeover_portfolio: PO.b58 }), E(`u${i}`, i, "unresolved_fill", { subject: null, actor: null, slot: 200_000 + i }, { op: "Trade", portfolios: [PB.b58, PO.b58] })]);
      store.db.exec("COMMIT; ANALYZE");
      const T1 = { positions: med(() => positionsOf(store, null, alice.b58, ok)), positionsPerMarketCut: med(() => fillsOf(store, alice.b58, A.b58, 1000, ok)), fills: med(() => fillsOf(store, alice.b58, undefined, 1000, ok)) };
      show("N10", { name, ...T1 });
      // under the cap the fold really runs: a second wallet with 2000 fills
      store.db.exec("BEGIN"); for (let i = 0; i < 2000; i++) { await d.insertTradeRows([{ ...(T(`b${i}`, i) as any), trader: bob.b58 }] as never); store.markSeen(`b${i}`, 300_000 + i); await d.insertLeanEvents([E(`b${i}`, i, "fill", { actor: bob.b58, subject: key(190 + (i >> 2) % Math.min(pfls, 40)).b58, slot: 300_000 + i }, { fill_ordinal: 0, fee_atoms: null })]); } store.db.exec("COMMIT");
      const T2 = { positions: med(() => positionsOf(store, null, bob.b58, ok)), fills: med(() => fillsOf(store, bob.b58, undefined, 1000, ok)) };
      show("N10 2000 fills folded", { name, ...T2 });
      for (const t of [...Object.values(T1), ...Object.values(T2)]) expect(t).toBeLessThan(PERF_MS);
    }
  }, 300_000);
});

const W = JSON.parse(readFileSync(new URL("./fixtures/rewrite-world.json", import.meta.url), "utf8"));
describe("the recorded world, step by step, default sources", () => {
  it("N6 every shown figure against the chain state after each transaction", async () => {
    const c = { n: 0 }, keys = (t: any): string[] => t.response.transaction.message.accountKeys.map((k: any) => k.pubkey ?? k), bytes = (s: string) => new Uint8Array(Buffer.from(s, "base64"));
    const rpc: RpcCall = async (method, params) => {
      const seen = W.txs.slice(0, c.n);
      if (method === "getSignaturesForAddress") { const [a, o] = params as [string, any]; let l = seen.filter((t: any) => keys(t).includes(a)).reverse(); if (o.before) l = l.slice(l.findIndex((t: any) => t.signature === o.before) + 1); return l.slice(0, o.limit).map((t: any) => ({ signature: t.signature, slot: t.response.slot, err: null })); }
      if (method === "getTransaction") return seen.find((t: any) => t.signature === params[0])?.response ?? null;
      return { context: { slot: seen.at(-1)?.response.slot ?? 0 }, value: (params[0] as string[]).map((k) => { for (let i = seen.length - 1; i >= 0; i--) { const s = seen[i].states[k]; if (s) return s.post ? { data: [s.post, "base64"], owner: bytes(s.post).length === 272 ? W.programs.propAmm : W.programs.core } : null; } return null; }) };
    };
    const clock = { t: 1e12 }, store = new LocalLeanStore(":memory:"), data = new MarketData(store.db, {}, [], () => clock.t);
    const programs = programsFromJson({ core: W.programs.core, propAmm: W.programs.propAmm, insurance: W.programs.insurance, dex: W.dex, coreRules: "rewrite-v1" });
    const ix = new Indexer({ store, rpc, programs, sources: [W.dex, W.programs.insurance], pollMs: 1000, now: () => clock.t, market: { data, dex: W.dex } });
    const wrong: string[] = []; let good = 0;
    for (c.n = 1; c.n <= W.txs.length; c.n++) {
      for (let i = 0; i < 6; i++) { clock.t += 1500; await ix.tick(); }
      const label = W.txs[c.n - 1].label;
      const now = new Map<string, any>(); for (const t of W.txs.slice(0, c.n)) for (const [k, s] of Object.entries<any>(t.states)) if (s.post) { const p = readRwPortfolio(bytes(s.post)); if (p) now.set(k, p); else now.delete(k); } else now.delete(k);
      for (const owner of new Set([...now.values()].map((p) => p.owner as string))) for (const p of positionsOf(store, data, owner, ix.status()).positions) {
        const l = now.get(p.portfolio)?.legs.find((x: any) => x.market === p.market && x.side !== SIDE.FLAT), held = l ? (l.side === SIDE.LONG ? l.rawBasis : -l.rawBasis) : 0n;
        const says = p.size === null ? null : (p.side === "long" ? "" : "-") + p.size;
        expect(["fold-only", "unknown"]).toContain(p.proof); if (p.entryPriceE6 !== null) expect(p.size).not.toBeNull();
        if (p.size !== null) { if (says !== String(held)) wrong.push(`${label}: ${says} ${p.source} entry ${p.entryPriceE6} chain ${held}`); else good++; }
        if (["matcher.afterUpdate", "trade.three", "takeover", "clear.maker"].includes(label)) show(label, [owner.slice(0, 4), says, p.proof, p.entryPriceE6, p.reason]);
      }
    }
    show("fees", store.db.prepare("SELECT json_extract(row,'$.detail.fee_atoms') f, json_extract(row,'$.detail.op') op, COUNT(*) c FROM lean_events WHERE kind='fill' GROUP BY 1,2").all());
    show("N6", { good, wrong }); expect(wrong).toEqual([]); expect(good).toBeGreaterThan(1000);
  }, 120_000);
});

describe("the paths next to the findings", () => {
  const markers = (w: any, slot: number) => w.store.db.prepare("SELECT slab_address m, json_extract(row,'$.detail.reason') why FROM lean_events WHERE kind='unresolved_fill' AND slot=? ORDER BY rowid").all(slot) as { m: string; why: string }[];
  const closed = (w: any) => (w.store.db.prepare("SELECT slab_address m, size, leg_index l FROM trades WHERE is_liquidation=1 ORDER BY leg_index").all() as any[]).map((r) => ({ ...r }));
  const step = async (w: any, n = 8) => { w.all(); await w.run(n); };
  /** vic is long 1.0 in A and in B (his own rows), and his portfolio was read */
  const two = async () => { const w = world(); w.trade(10, A.b58, PV.b58, vic.b58, PO.b58, oth.b58, M1, usd(100)); w.trade(11, B.b58, PV.b58, vic.b58, PO.b58, oth.b58, M1, usd(100)); w.w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1], [B.bytes, M1]])); await step(w); return w; };

  it("one Op 12, one market with a row and one whose state is not there: the second has a marker", async () => {
    const w = await two(); w.raw(30, [dex.b58, PV.b58, A.b58, B.b58], le(12)); w.w.acc.set(PV.b58, pfl(vic.bytes, [])); w.w.acc.delete(B.b58); await step(w);
    expect(closed(w)).toEqual([{ m: A.b58, size: "1000000", l: 1000 }]); expect(markers(w, 30).map((x) => x.m)).toEqual([B.b58]);
  });
  it("a position that a real read shows untouched has no marker; each market keeps its key whatever happened to the others", async () => {
    const w = await two(); w.raw(30, [dex.b58, PV.b58, A.b58, B.b58], le(12)); w.w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1]])); await step(w);
    expect(closed(w)).toEqual([{ m: B.b58, size: "1000000", l: 1001 }]); expect(markers(w, 30)).toEqual([]);
  });
  it("a node that has not seen the liquidation, or a state in which nothing shrank: no market is taken as untouched", async () => {
    for (const lag of [true, false]) { const w = await two(); w.raw(30, [dex.b58, PV.b58, A.b58, B.b58], le(12)); w.all(); if (lag) { w.w.slot = 29; w.w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1]])); } await w.run(); expect(closed(w)).toEqual([]); expect(markers(w, 30).map((x) => x.m)).toEqual([A.b58, B.b58]); }
  });
  it("Core closes a broke position whole: a rest means something else happened", async () => {
    const w = await two(); w.raw(30, [dex.b58, PV.b58, A.b58, B.b58], le(12)); w.w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1], [B.bytes, 1n]])); await step(w);
    expect(closed(w)).toEqual([]); expect(markers(w, 30).map((x) => x.m)).toContain(B.b58);
  });
  it("an Op 13 nobody listed, between the read and the Op 12: its position is not booked as liquidated", async () => {
    const w = await two(); w.raw(29, [B.b58, PV.b58], le(13)); w.raw(30, [dex.b58, PV.b58, A.b58, B.b58], le(12)); w.w.acc.set(PV.b58, pfl(vic.bytes, [])); await step(w);
    expect(closed(w)).toEqual([]); expect(markers(w, 30).map((x) => x.m)).toEqual([A.b58, B.b58]);
  });
  it("part of a position taken over: exact, also when harmless transactions follow; not when the owner sells after it, or the listing does not show it", async () => {
    const part = async (after: (w: any) => void) => { const w = await two(); w.raw(30, [dex.b58, PV.b58, PA.b58, alice.b58, A.b58], le(15, 400_000n)); after(w); w.w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, 600_000n], [B.bytes, M1]])); await step(w); return w; };
    const w = await part((x) => { x.raw(31, [dex.b58, PV.b58, A.b58, B.b58], le(10)); x.raw(32, [PV.b58, vic.b58, key(77).b58], le(22)); });
    expect(closed(w)).toEqual([{ m: A.b58, size: "400000", l: 1000 }]);
    expect(positionsOf(w.store, w.data, vic.b58, w.st()).positions.find((p) => p.market === A.b58)).toMatchObject({ size: "600000", entryPriceE6: "100000000", source: "stored-read" });
    const v = await part((x) => { x.trade(31, A.b58, PA.b58, alice.b58, PV.b58, vic.b58, 1n, usd(100)); }); expect(closed(v)).toEqual([]); expect(markers(v, 30)).toHaveLength(1);
    const u = await part((x) => { for (let i = 0; i < 11; i++) x.raw(31, [dex.b58, PV.b58, A.b58, B.b58], le(10)); }); expect(closed(u)).toEqual([]); // more to read than one liquidation is worth
  });
  it("an Op 11 in two markets at the mark, neither readable: a marker for each", async () => {
    const w = world(); const d = new Uint8Array(37), v = new DataView(d.buffer); d[0] = 11; for (const o of [1, 19]) v.setBigUint64(o + 2, M1, true);
    w.raw(10, [dex.b58, PA.b58, PV.b58, alice.b58, vic.b58, A.b58, B.b58], d); await step(w); expect(markers(w, 10).map((x) => x.m)).toEqual([A.b58, B.b58]);
  });
  it("a store from before: the liquidations are decoded again, rows stay, the missing markers come; a new store has nothing to repair", async () => {
    const w = await two(); expect(w.store.getMeta("liquidation_scope_v3")).not.toBeNull();
    w.raw(30, [dex.b58, PV.b58, A.b58, B.b58], le(12)); w.w.acc.set(PV.b58, pfl(vic.bytes, [])); await step(w); expect(closed(w)).toHaveLength(2);
    w.store.db.exec("DELETE FROM meta WHERE k='liquidation_scope_v3'"); w.store.db.prepare("DELETE FROM trades WHERE is_liquidation=1 AND slab_address=?").run(B.b58); w.store.db.prepare("DELETE FROM lean_events WHERE kind='liquidation' AND slab_address=?").run(B.b58); // what the old decoder left
    w.data.forgetSnapshot(PV.b58); w.w.acc.delete(PV.b58); const clock = { t: 1.8e12 }, ix = new Indexer({ store: w.store, rpc: (w.ix as any).o.rpc, programs: (w.ix as any).o.programs, sources: [dex.b58], pollMs: 1000, now: () => clock.t, market: { data: w.data, dex: dex.b58 } });
    expect(ix.complete()).toBe(false); for (let i = 0; i < 5; i++) { clock.t += 1500; await ix.tick(); }
    expect(ix.complete()).toBe(true); expect(closed(w)).toEqual([{ m: A.b58, size: "1000000", l: 1000 }]); expect(markers(w, 30).map((x) => x.m)).toContain(B.b58); expect(w.store.getMeta("liquidation_scope_v3")).not.toBeNull();
  });
  it("wind-down: what came before the last read as active keeps its figures, a position that was flat then is no doubt, what came after has none", async () => {
    const w = world(), P = (q: bigint) => w.w.acc.set(PA.b58, pfl(alice.bytes, q ? [[A.bytes, q]] : []));
    w.match(10, A.b58, PA.b58, alice.b58, true, M1, usd(100), usd(100)); P(M1); await step(w); const s = w.match(20, A.b58, PA.b58, alice.b58, false, M1, usd(110), usd(110)); P(0n); await step(w);
    w.w.acc.set(A.b58, mkt(110_000_000n, 1)); w.raw(300, [B.b58, PO.b58], le(10)); await step(w, 20); expect(w.data.activity(A.b58)).toEqual({ state: "winding-down", activeSlot: 21 });
    let f = fillsOf(w.store, alice.b58, undefined, 9, w.st(), w.data); expect(f).toMatchObject({ complete: true, reason: null }); expect(f.fills.find((x) => x.sig === s)!.realizedPnlAtoms).toBe("10000000"); expect(positionsOf(w.store, w.data, alice.b58, w.st()).positions).toEqual([]);
    // Core still lets her take over somebody's contracts (Op 11, `opens` = 0); an unseen clear may lie before it
    w.trade(400, A.b58, PA.b58, alice.b58, PB.b58, bob.b58, M1, usd(120)); P(M1); await step(w, 20);
    f = fillsOf(w.store, alice.b58, undefined, 9, w.st(), w.data); expect(f.complete).toBe(false); expect(f.fills[0]).toMatchObject({ realizedPnlAtoms: null }); expect(f.fills[0].realizedReason).toMatch(/winding down/); expect(f.fills.find((x) => x.sig === s)!.realizedPnlAtoms).toBe("10000000");
    expect(positionsOf(w.store, w.data, alice.b58, w.st()).positions[0]).toMatchObject({ size: null, entryPriceE6: null, source: null });
  });
  it("a market not read since the last fill, or never: no figure, though a stored read agrees", async () => {
    const w = world(); w.trade(10, A.b58, PA.b58, alice.b58, PB.b58, bob.b58, M1, usd(100)); w.w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); await step(w); const p = (d: MarketData) => positionsOf(w.store, d, alice.b58, w.st()).positions[0];
    expect(p(w.data).entryPriceE6).toBe("100000000");
    const late = new MarketData(w.store.db, {}, [], () => 1.7e12); (late as any).states.clear(); expect(p(late)).toMatchObject({ entryPriceE6: null, size: null }); expect(p(late).reason).toMatch(/has not been read: /);
    late.apply(A.b58, { data: mkt(0n), owner: core.b58 }, 9); expect(p(late)).toMatchObject({ entryPriceE6: null }); expect(p(late).reason).toMatch(/since the last fill/); late.apply(A.b58, { data: mkt(0n), owner: core.b58 }, 10); expect(p(late).entryPriceE6).toBe("100000000");
    late.apply(A.b58, null, 11); expect(positionsOf(w.store, late, alice.b58, w.st()).positions[0]).toMatchObject({ entryPriceE6: null, size: null }); // one empty answer closes nothing
    late.apply(A.b58, null, 12); expect(positionsOf(w.store, late, alice.b58, w.st()).positions).toEqual([]);
  });
  it("the state of a store from before says itself how long the market was active; the age of a read is measured, or null when it was not kept", () => {
    const store = new LocalLeanStore(":memory:"); new MarketData(store.db); const put = (m: string, s: object) => store.db.prepare("INSERT INTO market_state (market,state) VALUES (?,?)").run(m, JSON.stringify(s)); put(A.b58, { slot: 7, status: 0 }); put(B.b58, { slot: 7, status: 1 });
    let t = 1000; const d = new MarketData(store.db, {}, [], () => t); expect(d.activity(A.b58)).toEqual({ state: "active", activeSlot: 7 }); expect(d.activity(B.b58)).toEqual({ state: "winding-down", activeSlot: -1 }); d.apply(A.b58, { data: mkt(0n, 1), owner: core.b58 }, 9); expect(d.activity(A.b58)).toEqual({ state: "winding-down", activeSlot: 7 });
    d.saveSnapshot(PA.b58, 5, pfl(alice.bytes, [])); t = 4000; expect(d.ageOf(d.snapshot(PA.b58)!.readMs!)).toBe(3000);
  });
  it("the fee: from Core's rule where the mark or a pure close proves it, checked against a measured one, never for a RiskController fill", async () => {
    const w = world(), x = async (i: number, side: string, size: string, detail: object) => { const d = w.store.deps(); await d.insertTradeRows([{ tx_signature: `x${i}`, leg_index: 0, slab_address: A.b58, trader: alice.b58, side, size, price: 1, fee: 0, is_liquidation: false, created_at: new Date(1.7e12 + i * 1000).toISOString() } as never]); w.store.markSeen(`x${i}`, 100 + i); await d.insertLeanEvents([{ signature: `x${i}`, ix_index: 0, inner_index: 1e6, kind: "fill", slab_address: A.b58, actor: alice.b58, subject: PA.b58, amount: size, slot: 100 + i, block_time: null, detail: { fill_ordinal: 0, fee_atoms: null, ...detail } } as never]); };
    await step(w); await x(1, "long", "1000", { mark_price_e6: "1000001" }); await x(2, "short", "400", {}); await x(3, "long", "1000", {}); await x(4, "long", "1000", { mark_price_e6: "1000001", via: "RiskController" }); await x(5, "long", "1000", { mark_price_e6: "1000001", fee_atoms: "1" }); await x(6, "long", "1000", { mark_price_e6: "1000001", fee_atoms: "3" }); await x(7, "long", "1000", { at_mark: true });
    const f = fillsOf(w.store, alice.b58, undefined, 99, { ...w.st(), slot: 200 }).fills.reverse(); expect(f.map((y) => y.feeTakerAtoms)).toEqual(["2", "0", null, null, null, "2", "1"]); // ceil(ceil(1000 x 1.000001) x 10 bps) = 2
    expect(f[2].feeReason).toMatch(/mark at the fill is not known/); expect(f[3].feeReason).toMatch(/controller's own fee/); expect(f[4].feeReason).toMatch(/does not fit/);
  });
  it("complete is false, with the reason, for everything the list leaves out; only for the market asked for", async () => {
    const make = async (kind: string, o: object, detail: object) => { const w = world(); w.match(10, A.b58, PA.b58, alice.b58, true, M1, usd(100), usd(100)); w.w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); await step(w); await w.store.deps().insertLeanEvents([{ signature: "e", ix_index: 0, inner_index: 5, kind, slab_address: B.b58, actor: null, subject: null, amount: null, slot: 11, block_time: null, detail, ...o } as never]); return (m?: string) => fillsOf(w.store, alice.b58, m, 9, w.st(), w.data); };
    expect((await make("matcher_bound", {}, {}))()).toMatchObject({ complete: true, reason: null });
    for (const [kind, o, detail, why] of [["fill", { subject: PB.b58 }, { short_portfolio: PA.b58 }, /seller or the maker/], ["fill", { subject: PB.b58 }, { lp_portfolio: PA.b58 }, /seller or the maker/], ["liquidation", { subject: PB.b58 }, { mode: "takeover", takeover_portfolio: PA.b58 }, /takeover/], ["rc_drain", { subject: PA.b58 }, {}, /RiskController/],
      ["unresolved_fill", {}, { op: "Trade", portfolios: [PB.b58, PA.b58] }, /could not be read/], ["unresolved_fill", {}, { op: "Trade", portfolios: [PA.b58, PB.b58] }, /could not be read/], ["dead_leg_cleared", { subject: PA.b58 }, {}, /cleared/]] as const) {
      const ask = await make(kind, o, detail), all = ask(); expect(all.complete, kind).toBe(false); expect(all.reason).toMatch(why); expect(ask(B.b58).complete).toBe(false); expect(ask(A.b58)).toMatchObject({ complete: true, reason: null }); expect(all.fills[0].realizedPnlAtoms).toBe("0");
    }
    for (const slab of [null, A.b58]) { const ask = await make("unresolved_fill", { slab_address: slab }, { op: "Trade" }); expect(ask().complete).toBe(false); expect(ask(A.b58).complete).toBe(false); }
  });
});
