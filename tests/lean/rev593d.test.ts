/** Fourth review of #593. A failing case is a finding (see REVIEW-593d.md). Run: npx vitest run tests/lean/rev593d.test.ts --maxWorkers=2 */
import { describe, expect, it } from "vitest";
import { ingestLean, programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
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
type Tx = { sig: string; slot: number; accounts: string[]; data: Uint8Array; inner?: any[]; program?: string; /** other accounts of the transaction (a second source) */ also?: string[] };
function world(manifest: { market: string }[] = []) {
  const txs: Tx[] = [], acc = new Map<string, Uint8Array>();
  /** what the nodes of the RPC pool show: `listTo` / `readAt` = a node that is behind; `prunedTo` = signatures up to there are not listed any more */
  const w = { n: 0, slot: 0, listTo: Infinity, readAt: null as null | { slot: number; acc: Map<string, Uint8Array> }, prunedTo: -1, /** one address whose listing comes from a node that is behind */ behind: {} as Record<string, number>, sources: [] as string[], minSlots: [] as [string, number | undefined][], asked: [] as string[], /** a provider that does not know minContextSlot */ lenient: false, pollMs: 1000, /** getTransaction answers null for these */ noTx: new Set<string>(), /** answers of getTransaction that lack the inner instructions, or the accounts and the instructions */ partial: new Map<string, "inner" | "keys">() };
  const rpc: RpcCall = async (m, p) => {
    const seen = txs.slice(0, w.n); w.minSlots.push([m, (p[1] as any)?.minContextSlot]);
    if (m === "getSignaturesForAddress") {
      const o = p[1] as any; w.asked.push(p[0] as string); if (!w.lenient && o.minContextSlot !== undefined && o.minContextSlot > Math.min(w.listTo, w.behind[p[0] as string] ?? Infinity)) throw new Error("-32016 Minimum context slot has not been reached");
      let l = seen.filter((t) => (t.accounts.includes(p[0] as string) || !!t.also?.includes(p[0] as string)) && t.slot <= Math.min(w.listTo, w.behind[p[0] as string] ?? Infinity) && t.slot > w.prunedTo).reverse(); if (o.before) l = l.slice(l.findIndex((t) => t.sig === o.before) + 1);
      return l.slice(0, o.limit).map((t) => ({ signature: t.sig, slot: t.slot, err: null }));
    }
    if (m === "getTransaction") { if (w.noTx.has(p[0] as string)) return null; const t = seen.find((x) => x.sig === p[0])!, how = w.partial.get(t.sig); if (how) return { slot: t.slot, blockTime: 1_700_000_000 + t.slot, transaction: { message: how === "keys" ? { accountKeys: [{ pubkey: key(99).b58, signer: true }], instructions: [] } : { accountKeys: [{ pubkey: key(99).b58, signer: true }, ...t.accounts], instructions: [{ programId: t.program ?? core.b58, accounts: t.accounts, data: encodeBase58(t.data) }] } }, meta: { err: null, logMessages: null, ...(how === "keys" ? { innerInstructions: [] } : {}) } }; return { slot: t.slot, blockTime: 1_700_000_000 + t.slot, transaction: { message: { accountKeys: [{ pubkey: key(99).b58, signer: true }, ...t.accounts], instructions: [{ programId: t.program ?? core.b58, accounts: t.accounts, data: encodeBase58(t.data) }] } }, meta: { err: null, logMessages: null, innerInstructions: t.inner ? [{ index: 0, instructions: t.inner }] : [] } }; }
    const from = w.readAt?.acc ?? acc, slot = w.readAt?.slot ?? w.slot;
    return { context: { slot }, value: (p[0] as string[]).map((k) => { const a = from.get(k); return a ? { data: [Buffer.from(a).toString("base64"), "base64"], owner: core.b58 } : null; }) };
  };
  const clock = { t: 1.7e12 }, store = new LocalLeanStore(":memory:"), programs = programsFromJson({ core: core.b58, propAmm: amm.b58, dex: dex.b58, coreRules: "rewrite-v1" });
  const data = new MarketData(store.db, {}, manifest, () => clock.t, [ctxk.b58]);
  const make = () => new Indexer({ store, rpc, programs, sources: [dex.b58, ...w.sources], pollMs: w.pollMs, now: () => clock.t, market: { data, dex: dex.b58 } });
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
  const st = () => x.ix.status();
  raw(1, [dex, key(98), key(97), key(96), key(95), key(94)].map((k) => k.b58), new Uint8Array([0, 0])); // the Dex itself: the listing is whole from the start
  market(A.b58, 1); market(B.b58, 1); for (const [p, o] of [[PA, alice], [PB, bob], [PV, vic], [PO, oth]]) raw(2, [dex.b58, p.b58, o.b58], le(5));
  settings(); acc.set(A.b58, mkt(usd(100))); acc.set(B.b58, mkt(usd(100)));
  return { w, acc, txs, store, data, x, make, run, raw, market, trade, match, update, all, st, pos: (o: string) => positionsOf(store, data, o, st()), fills: (o: string) => fillsOf(store, o, undefined, 99, st(), data) };
}
const step = async (w: ReturnType<typeof world>, n = 8) => { w.all(); await w.run(n); };

  /** alice opens in A and in B with ONE Op 23 (two markets) */
  const both = (w: ReturnType<typeof world>, slot: number, buys: boolean, n: bigint) => {
    const req = new Uint8Array(112), r = new DataView(req.buffer); req[0] = 2; req[1] = 2; r.setBigUint64(8, n, true);
    for (const o of [16, 64]) { req[o] = buys ? 1 : 0; r.setBigUint64(o + 16, M1, true); r.setBigUint64(o + 24, usd(100), true); r.setBigUint64(o + 32, 10_000n, true); }
    const row = () => le(0, buys ? 1 : 0, M1, buys ? 1n << 50n : 1n);
    w.txs.push({ sig: `T${slot}`, slot, accounts: [dex.b58, PA.b58, alice.b58, PO.b58, amm.b58, ctxk.b58, key(122).b58, A.b58, B.b58], data: new Uint8Array([23, ...row(), ...row()]), inner: [{ programId: amm.b58, accounts: [ctxk.b58], data: encodeBase58(req), stackHeight: 2 }] });
  };
describe("rev593d", () => {
  it("D1 a known transaction that cannot be fetched: the wallet closed and opened again, the old entry is shown with complete: true", async () => {
    const w = world(); w.match(10, A.b58, PA.b58, alice.b58, true, M1, usd(100)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); await step(w);
    const s = w.trade(20, A.b58, PO.b58, oth.b58, PA.b58, alice.b58, M1, usd(120)); w.trade(30, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(140)); w.w.noTx.add(s); await step(w, 60); // 90 s of passes
    const p = w.pos(alice.b58), f = w.fills(alice.b58); show("D1", { failing: w.x.ix.failing, err: w.x.ix.lastErr, passAge: "0-1.5 s", complete: p.complete, p: p.positions[0], fills: f.fills.length, fc: f.complete });
    expect(w.x.ix.failing).toBe(true); expect.soft(p.complete && p.positions[0]?.entryPriceE6 === "100000000").toBe(false); expect.soft(f.complete).toBe(false);
  });
  it("D2 a trade in two markets that could not be read, closed again the same way: the list is empty and complete", async () => {
    const w = world(); await step(w); both(w, 10, true, 1n); w.match(11, A.b58, PB.b58, bob.b58, true, M1, usd(100)); w.update(12, 500n); both(w, 13, false, 3n); w.match(14, A.b58, PB.b58, bob.b58, true, M1, usd(100)); w.update(15, 0n); await step(w);
    const n = (w.store.db.prepare("SELECT COUNT(*) c FROM lean_events WHERE kind='unresolved_fill'").get() as any).c, f = w.fills(alice.b58); show("D2", { markers: n, f }); expect(n).toBeGreaterThan(0); expect(f.fills.length === 0 && f.complete).toBe(false);
  });
  it("D2b the same, still open, and the process restarts before the portfolio was read: no position, complete", async () => {
    const w = world(); await step(w); both(w, 10, true, 1n); w.match(11, A.b58, PB.b58, bob.b58, true, M1, usd(100)); w.update(12, 500n); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1], [B.bytes, M1]]));
    w.w.readAt = { slot: 9, acc: new Map(w.acc) }; w.w.lenient = true; await step(w); w.x.ix = w.make(); w.w.readAt = null; await w.run(20);
    const p = w.pos(alice.b58); show("D2b", { markers: w.store.db.prepare("SELECT slot, slab_address m FROM lean_events WHERE kind='unresolved_fill'").all(), snap: !!w.data.snapshot(PA.b58), p }); expect(p.positions.length === 0 && p.complete).toBe(false);
  });
  it("D3 the size of a takeover on a side that was cut is in units, not contracts", async () => {
    const w = world(); w.trade(10, B.b58, PA.b58, alice.b58, PV.b58, vic.b58, M1, usd(100)); w.trade(11, B.b58, PB.b58, bob.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PV.b58, pfl(vic.bytes, [[B.bytes, -M1]])); w.acc.set(PA.b58, pfl(alice.bytes, [[B.bytes, M1]])); await step(w);
    w.raw(30, [dex.b58, PV.b58, B.b58], le(12)); w.acc.set(PV.b58, pfl(vic.bytes, [])); await step(w); // the longs keep 2.0 units and hold 1.0 contracts: alice has 0.5
    w.raw(40, [dex.b58, PA.b58, PO.b58, oth.b58, B.b58], le(15, 5n * M1)); w.acc.set(PA.b58, pfl(alice.bytes, [])); await step(w); // all of it taken over: 0.5 contracts
    const f = w.fills(alice.b58); show("D3", { f: f.fills[0], complete: f.complete }); expect(f.fills[0].liquidation).toBe(true); expect([null, "500000"]).toContain(f.fills[0].size);
  });
  it("D4 a new database on an RPC that does not list the beginning: a close is booked as an opening", async () => {
    const w = world([{ market: A.b58 }]); w.trade(10, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(100)); w.w.prunedTo = 15; w.match(20, A.b58, PA.b58, alice.b58, false, M1, usd(120)); w.raw(25, [PA.b58, alice.b58], le(19)); w.acc.delete(PA.b58);
    await step(w, 20); // the market is known from the manifest
    const f = w.fills(alice.b58), p = w.pos(alice.b58); show("D4", { f: f.fills[0], complete: f.complete, p: p.positions[0], pc: p.complete });
    expect.soft([undefined, null, "20000000"]).toContain(f.fills[0]?.realizedPnlAtoms); expect.soft(p.positions.filter((x) => x.entryPriceE6 !== null)).toEqual([]);
  });
  it("D5 the new version, back to the old one, the new one again: what the old one wrote in between is trusted", async () => {
    const w = world(); await step(w); const t = w.match(10, A.b58, PA.b58, alice.b58, true, M1, usd(100)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); await step(w);
    // what 7287f8c recorded in finding 1 of the third review (C1): the trade at the maker's later settings
    w.store.db.exec("UPDATE trades SET price=105"); w.x.ix = w.make(); await w.run(12); const p = w.pos(alice.b58).positions[0]; show("D5", { chain: t.px.toString(), p }); expect([null, "100000000"]).toContain(p.entryPriceE6);
  });
  it("D6 a takeover that could not be read cuts nobody, and still blanks the market for everybody", async () => {
    const w = world(); w.trade(10, B.b58, PB.b58, bob.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PB.b58, pfl(bob.bytes, [[B.bytes, M1]])); w.trade(11, B.b58, PO.b58, oth.b58, PV.b58, vic.b58, M1, usd(100));
    w.raw(30, [dex.b58, PV.b58, PO.b58, oth.b58, B.b58], le(15, M1)); await step(w, 20); show("D6", w.pos(bob.b58).positions[0]); // information, not a wrong figure
  });
  it("D7 throughSlot after a restart", async () => {
    const w = world(); w.trade(10, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); await step(w); const a = w.pos(alice.b58).throughSlot; w.x.ix = w.make(); await w.run(4); const b = w.pos(alice.b58); show("D7", { before: a, after: b.throughSlot, complete: b.complete });
  });
  it("D8 one empty answer for an existing market: the market counts as used twice for good", async () => {
    const w = world(); w.trade(10, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); await step(w); w.data.apply(A.b58, null, 50); w.data.apply(A.b58, { data: mkt(usd(100)), owner: core.b58 }, 60); show("D8", w.pos(alice.b58).positions[0]);
  });
  it("D9 how much is null: ordinary sessions, read live and read from cold by a new database", async () => {
    const c = { live: [0, 0, 0, 0], cold: [0, 0, 0, 0] };
    for (let seed = 1; seed <= 30; seed++) {
      let r = seed * 7919; const rnd = (n: number) => { r = (r * 1103515245 + 12345) % 2147483648; return Math.floor((r / 2147483648) * n); };
      for (const how of ["live", "cold"] as const) { r = seed * 7919; const w = world(); await step(w); let pos = 0n, slot = 10;
        for (let k = 0; k < 10; k++) { slot += 3; const buys = pos <= 0n || rnd(2) === 0; w.match(slot, A.b58, PA.b58, alice.b58, buys, M1, usd(100 + k)); pos += buys ? M1 : -M1; w.acc.set(PA.b58, pfl(alice.bytes, pos === 0n ? [] : [[A.bytes, pos]])); w.match(slot + 1, B.b58, PB.b58, bob.b58, true, M1, usd(100)); if (how === "live") await step(w, 3); }
        await step(w, 20); const p = w.pos(alice.b58).positions, f = w.fills(alice.b58).fills, a = c[how]; a[0] += p.filter((x) => x.entryPriceE6 !== null).length; a[1] += pos === 0n ? 0 : 1; a[2] += f.filter((x) => x.realizedPnlAtoms !== null).length; a[3] += 10; }
    }
    show("D9 [entries given, positions held, realised given, fills]", c); expect(c.live[0]).toBe(c.live[1]);
  }, 300_000);
  it("D11 a new database after ONE change of the maker's settings: the matcher fills before it cannot be read any more", async () => {
    const w = world(); await step(w); let pos = 0n; for (let k = 0; k < 10; k++) { const buys = k % 3 !== 2; w.match(10 + 3 * k, A.b58, PA.b58, alice.b58, buys, M1, usd(100 + k)); pos += buys ? M1 : -M1; } w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, pos]])); w.update(60, 5n); await step(w, 20);
    const p = w.pos(alice.b58).positions[0], f = w.fills(alice.b58); show("D11", { listed: f.fills.length, of: 10, complete: f.complete, entry: p.entryPriceE6 }); expect(p.entryPriceE6).toBeNull(); expect(f.complete).toBe(false); // null, not wrong
  });
  it("D10 cost with market reads: a wallet that is the seller, maker and taker of 100k fills, and 5k unread fills that name it", async () => {
    const w = world(); await step(w); const d = w.store.deps(), ms = [A, B].map((x) => x.b58); w.store.db.exec("BEGIN");
    for (let i = 0; i < 100_000; i++) { const E = (sig: string, kind: string, o: any, detail: any) => ({ signature: sig, ix_index: 0, inner_index: 1e6, kind, slab_address: ms[i % 2], actor: oth.b58, subject: PO.b58, amount: "1", slot: 1000 + i, block_time: null, detail, ...o }) as never;
      await d.insertLeanEvents([E(`s${i}`, "fill", {}, { fill_ordinal: 0, fee_atoms: null, short_portfolio: PA.b58, short_owner: alice.b58, lp_portfolio: PA.b58 })]); if (i < 5000) await d.insertLeanEvents([E(`u${i}`, "unresolved_fill", { slab_address: null }, { op: "TradeWithMatcher", portfolios: [PA.b58, PO.b58] })]);
      if (i < 2000) { await d.insertTradeRows([{ tx_signature: `t${i}`, leg_index: 0, slab_address: ms[i % 2], trader: alice.b58, side: rndSide(i), size: String(333_333 + i), price: 100 + i / 1e3, fee: 0, is_liquidation: false, created_at: new Date(1.7e12 + i * 400).toISOString() } as never]); w.store.markSeen(`t${i}`, 200_000 + i); await d.insertLeanEvents([E(`t${i}`, "fill", { actor: alice.b58, subject: PA.b58, slot: 200_000 + i }, { fill_ordinal: 0, fee_atoms: null, mark_price_e6: "100000000" })]); } }
    w.store.db.exec("COMMIT; ANALYZE"); const med = (f: () => void) => { const a = [0, 1, 2, 3, 4].map(() => { const t = performance.now(); f(); return performance.now() - t; }).sort((x, y) => x - y); return Math.round(a[2] * 10) / 10; };
    const t = { positions: med(() => w.pos(alice.b58)), fills: med(() => w.fills(alice.b58)), market: med(() => fillsOf(w.store, alice.b58, A.b58, 1000, w.st(), w.data)) }; show("D10 ms", t); for (const x of Object.values(t)) expect(x).toBeLessThan(300);
  }, 300_000);
});
/** the same mistakes next to the ones the review found (the property test has them at random; here each has a name) */
describe("rev593d, neighbours", () => {
  const long = async (o: { also?: (w: ReturnType<typeof world>) => void } = {}) => { const w = world(); w.trade(10, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); o.also?.(w); await step(w); return w; };
  const entry = (w: ReturnType<typeof world>, o = alice.b58) => w.pos(o).positions[0]?.entryPriceE6;
  it("the proven case: a read, the slot it is exact at, complete", async () => { const w = await long(), p = w.pos(alice.b58); expect(p).toMatchObject({ complete: true, reason: null, throughSlot: 11 }); expect(p.positions[0]).toMatchObject({ entryPriceE6: "100000000", source: "stored-read", exactAt: 11 }); });
  it("1 a transaction that is known and not read stays known over a restart, also when the next listing lags; read at last, everything is there", async () => {
    const w = await long(), s = w.match(20, A.b58, PA.b58, alice.b58, false, M1, usd(120)).sig; w.trade(30, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(140)); w.w.noTx.add(s); await step(w); w.x.ix = w.make(); w.w.listTo = 15; await w.run(3);
    expect(w.x.ix.status()).toMatchObject({ complete: true, unread: 20 }); expect(w.pos(alice.b58).complete).toBe(false); expect(entry(w)).toBeNull(); expect(w.x.ix.complete()).toBe(false);
    w.w.listTo = Infinity; w.w.noTx.clear(); await w.run(20); expect(w.pos(alice.b58).complete).toBe(true); expect(entry(w)).toBe("140000000");
  });
  it("1 throughSlot never passes a transaction that is being read, and survives a restart", async () => {
    const w = await long(); w.w.noTx.add(w.trade(20, B.b58, PB.b58, bob.b58, PO.b58, oth.b58, M1, usd(100))); await step(w, 2); expect(w.x.ix.status().slot).toBe(19); w.x.ix = w.make(); expect(w.x.ix.status()).toMatchObject({ slot: 19, unread: 20 });
  });
  it("1 the RPC keeps less than the time the indexer was down: what was known before ends there, for good, and complete is false", async () => {
    const w = await long(); w.match(20, A.b58, PA.b58, alice.b58, false, M1, usd(120)); w.w.prunedTo = 25; w.trade(30, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(140)); w.x.ix = w.make(); await step(w, 20);
    expect(entry(w)).toBeNull(); expect(w.pos(alice.b58).complete).toBe(false); expect(w.fills(alice.b58).fills.find((x) => x.slot === 30)!.realizedPnlAtoms).toBeNull(); expect(w.fills(alice.b58).fills.find((x) => x.slot === 10)!.realizedPnlAtoms).toBe("0"); // before the gap: proven
  });
  it("1 a pushed transaction that no listing shows: missing after five seconds; forgotten only when the listing has passed it and the RPC does not know it either", async () => {
    const w = await long(), ix = w.x.ix as any; ix.pending.set("X", { source: dex.b58, slot: 20, at: ix.now(), next: 0, tries: 0, asked: ix.now() }); w.w.noTx.add("X"); await w.run(2); expect(w.x.ix.status()).toMatchObject({ slot: 11, unread: null }); expect(entry(w)).toBe("100000000"); // as of slot 11
    await w.run(60); expect(w.x.ix.status().unread).toBe(20); expect(entry(w)).toBeNull(); expect(w.pos(alice.b58).complete).toBe(false);
    w.trade(30, B.b58, PB.b58, bob.b58, PV.b58, vic.b58, M1, usd(100)); await step(w, 60); expect(w.x.ix.status()).toMatchObject({ slot: 31, unread: null }); expect(entry(w)).toBe("100000000");
  });
  it("1 a signature that another source showed first does not prove that the Dex's listing joins the one before", async () => {
    const lau = key(77).b58, w = world(); w.w.sources = [lau]; w.x.ix = w.make(); w.trade(10, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(100)); await step(w); expect(entry(w)).toBe("100000000");
    w.match(20, A.b58, PA.b58, alice.b58, false, M1, usd(120)); w.trade(30, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(140)); w.txs[w.txs.length - 1].also = [lau]; w.w.behind = { [dex.b58]: 15 }; await step(w); // 30 is known, 20 is not
    w.w.behind = {}; w.w.prunedTo = 25; await w.run(20); expect(w.store.db.prepare("SELECT COUNT(*) c FROM lean_events WHERE signature LIKE 'gap:%'").get()).toEqual({ c: 1 }); expect(entry(w)).toBeNull(); expect(w.pos(alice.b58).complete).toBe(false);
  });
  it("1 the Dex's listing is paged back to where the last one ended, also over a signature that another source has marked as read", async () => {
    const w = await long(); w.match(20, A.b58, PA.b58, alice.b58, false, M1, usd(120)); w.trade(21, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(140)); let last = ""; for (let i = 0; i < 110; i++) last = w.trade(30 + i, B.b58, PB.b58, bob.b58, PV.b58, vic.b58, 1n, usd(100));
    w.store.markSeen(last, 139); await step(w, 20); expect(w.store.db.prepare("SELECT COUNT(*) c FROM lean_events WHERE signature LIKE 'gap:%'").get()).toEqual({ c: 0 }); expect(entry(w)).toBe("140000000"); expect(w.pos(alice.b58).complete).toBe(true);
  });
  /** the same call made by another program: it is in the inner instructions only */
  const through = (w: ReturnType<typeof world>, i: number) => { const t = w.txs[i]; t.inner = [{ programId: t.program ?? core.b58, accounts: t.accounts, data: encodeBase58(t.data), stackHeight: 2 }]; t.program = key(55).b58; t.data = new Uint8Array([1]); return t.sig; };
  it("1 an answer without the inner instructions, or without the accounts, is no answer: a trade made by another program would look like nothing", async () => {
    for (const how of ["inner", "keys"] as const) {
      const w = await long(), i = w.txs.length; w.trade(30, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(200)); w.w.partial.set(through(w, i), how); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, 2n * M1]])); await step(w);
      expect(w.x.ix.status().unread).toBe(30); expect(entry(w)).toBeNull(); expect(w.pos(alice.b58).complete).toBe(false); expect(w.fills(alice.b58).complete).toBe(false); w.w.partial.clear(); await w.run(20); expect(w.x.ix.status().unread).toBeNull(); expect(w.pos(alice.b58)).toMatchObject({ complete: true }); expect(w.pos(alice.b58).positions[0]).toMatchObject({ size: "2000000", entryPriceE6: null }); // read now: another program's Op 11 has no owner to list it for, so it leaves a marker
    }
  });
  it("1 the maker's settings changed in a transaction whose answer lacks a part: they are not shown unchanged", async () => {
    for (const how of ["inner", "keys"] as const) {
      const w = world(); await step(w); const t = w.match(10, A.b58, PA.b58, alice.b58, true, M1, usd(100)); w.match(11, B.b58, PB.b58, bob.b58, true, M1, usd(100)); const i = w.txs.length; w.update(12, 500n); w.w.partial.set(through(w, i), how); await step(w);
      expect(t.px).toBe(usd(100)); expect([undefined, null, "100000000"]).toContain(w.fills(alice.b58).fills[0]?.priceE6); expect([undefined, null, "100000000"]).toContain(entry(w));
    }
  });
  it("3 the state after a takeover: what the victim did right after it, in an answer that lacks a part, is not taken for nothing", async () => {
    for (const how of ["inner", "keys"] as const) {
      const w = await long(); w.raw(30, [dex.b58, PA.b58, PO.b58, oth.b58, A.b58], le(15, 5n * M1)); const i = w.txs.length; w.trade(31, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, 300_000n, usd(100)); w.w.partial.set(through(w, i), how); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, 300_000n]])); await step(w);
      expect([undefined, null, "1000000"]).toContain(w.fills(alice.b58).fills.find((x) => x.liquidation)?.size); expect(w.fills(alice.b58).complete).toBe(false); // it was 1.0, not 1.0 - 0.3
    }
  });
  it("3 a clear that another source shows before the Dex's listing has reached it gets no size from the part that is read", async () => {
    const lau = key(77).b58, w = world(); w.w.sources = [lau]; w.x.ix = w.make(); w.trade(10, A.b58, PA.b58, alice.b58, PB.b58, bob.b58, M1, usd(100)); await step(w);
    w.match(20, A.b58, PA.b58, alice.b58, false, 400_000n, usd(120)); w.raw(30, [A.b58], le(14)); w.txs[w.txs.length - 1].also = [lau]; w.raw(31, [A.b58, PA.b58], le(13)); w.txs[w.txs.length - 1].also = [lau]; w.acc.set(A.b58, mkt(usd(100), { status: 1 })); w.w.behind = { [dex.b58]: 15 }; await step(w); w.w.behind = {}; await w.run(20);
    const rows = w.store.db.prepare("SELECT size FROM trades WHERE trader=? AND kind IS NOT NULL").all(alice.b58) as { size: string }[]; expect(rows.filter((x) => x.size !== "600000")).toEqual([]);
  });
  it("2 an instruction of Core this code does not know ends every proof at its slot; one that is known to move nothing does not", async () => {
    const w = await long(); w.raw(20, [dex.b58, PO.b58, oth.b58], le(60)); await step(w); expect(entry(w)).toBeNull(); expect(w.pos(alice.b58).complete).toBe(false);
    const v = await long(); v.raw(20, [dex.b58, PB.b58, bob.b58], le(5)); await step(v); expect(entry(v)).toBe("100000000");
  });
  it("2 a two-market trade that could not be read ends the proof in both markets, and in no other wallet's", async () => {
    const w = await long({ also: (x) => x.trade(11, B.b58, PB.b58, bob.b58, PV.b58, vic.b58, M1, usd(100)) }); both(w, 20, true, 1n); w.match(21, A.b58, PO.b58, oth.b58, true, M1, usd(100)); w.update(22, 500n); w.w.readAt = { slot: 19, acc: new Map(w.acc) }; w.w.lenient = true; await step(w); w.w.readAt = null; w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, 2n * M1], [B.bytes, M1]])); await w.run(20);
    const p = w.pos(alice.b58); expect(w.fills(alice.b58).complete).toBe(false); expect(p.positions.map((x) => x.market).sort()).toEqual([A.b58, B.b58].sort()); expect(p.positions.every((x) => x.entryPriceE6 === null)).toBe(true); expect(entry(w, bob.b58)).toBe("100000000");
  });
  it("3 the size of a liquidation: given where no side was cut, not after a cut; two in one transaction of the same slot are not each other's proof", async () => {
    const w = world(); w.trade(10, A.b58, PV.b58, vic.b58, PO.b58, oth.b58, M1, usd(100)); w.trade(11, B.b58, PV.b58, vic.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1], [B.bytes, M1]])); await step(w);
    w.raw(20, [dex.b58, PV.b58, A.b58, B.b58], le(12)); w.acc.set(PV.b58, pfl(vic.bytes, [])); await step(w); expect(w.fills(vic.b58).fills.filter((x) => x.liquidation).map((x) => x.size)).toEqual(["1000000", "1000000"]); // one in each market
    w.trade(30, A.b58, PV.b58, vic.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(PV.b58, pfl(vic.bytes, [[A.bytes, M1]])); await step(w); w.raw(40, [dex.b58, PV.b58, A.b58], le(12)); w.acc.set(PV.b58, pfl(vic.bytes, [])); await step(w);
    const f = w.fills(vic.b58).fills.find((x) => x.slot === 40)!; expect(f.size).toBeNull(); expect(f.priceReason).toMatch(/units/);
  });
  it("4 a listing without its beginning: a market created and a portfolio opened inside it are proven, the list is not complete", async () => {
    const w = world(); w.w.prunedTo = 5; const C = key(30), P = key(31), carol = key(32); w.market(C.b58, 6); w.raw(7, [dex.b58, P.b58, carol.b58], le(5)); w.acc.set(C.b58, mkt(usd(100))); w.trade(10, C.b58, P.b58, carol.b58, PO.b58, oth.b58, M1, usd(100)); w.acc.set(P.b58, pfl(carol.bytes, [[C.bytes, M1]])); w.trade(11, C.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(100)); await step(w, 20);
    expect(entry(w, carol.b58)).toBe("100000000"); expect(w.pos(carol.b58)).toMatchObject({ complete: false }); expect(w.pos(carol.b58).reason).toMatch(/beginning/); expect(entry(w)).toBeNull(); expect(w.pos(alice.b58).positions[0].reason).toMatch(/opening/);
  });
  it("4 the opening of a portfolio at an address used before is not the opening of the first one's fills", async () => {
    const w = world(); w.w.prunedTo = 5; const C = key(30); w.market(C.b58, 6); w.acc.set(C.b58, mkt(usd(100))); w.trade(10, C.b58, PO.b58, oth.b58, PA.b58, alice.b58, M1, usd(90)); w.trade(20, C.b58, PA.b58, alice.b58, PO.b58, oth.b58, M1, usd(100)); w.raw(30, [PA.b58, alice.b58], le(19)); w.raw(31, [dex.b58, PA.b58, alice.b58], le(5)); await step(w, 20);
    expect(w.fills(alice.b58).fills.find((x) => x.slot === 20)!.realizedPnlAtoms).toBeNull();
  });
  it("5 what older code wrote is decoded again, whenever it wrote it: its rows carry no mark of these rules", async () => {
    const w = world(); await step(w); const t = w.match(10, A.b58, PA.b58, alice.b58, true, M1, usd(100)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, M1]])); await step(w); expect(entry(w)).toBe("100000000");
    // the older version: price and event from the maker's later settings; it does not know the column `rules`
    w.store.db.exec(`UPDATE trades SET price=105 WHERE tx_signature='${t.sig}'; UPDATE lean_events SET row=json_set(row,'$.detail.exec_price_e6','105000000') WHERE signature='${t.sig}' AND kind='fill'; UPDATE seen SET rules=NULL WHERE signature='${t.sig}'`);
    w.x.ix = w.make(); expect(entry(w)).toBeNull(); await w.run(20); expect([null, "100000000"]).toContain(entry(w)); expect(["105000000"]).not.toContain(w.fills(alice.b58).fills[0]?.priceE6);
  });
  it("a stored read newer than the listing says nothing about the slot of the answer, and what contradicts the fills takes the entry away", async () => {
    const w = await long(); w.match(20, A.b58, PA.b58, alice.b58, false, 400_000n, usd(120)); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, 600_000n]])); w.w.listTo = 15; w.all(); w.data.saveSnapshot(PA.b58, 21, pfl(alice.bytes, [[A.bytes, 600_000n]])); const p = w.pos(alice.b58).positions[0]; expect(p).toMatchObject({ size: null, entryPriceE6: null, readSlot: null });
    w.w.listTo = Infinity; await w.run(20); expect(w.pos(alice.b58).positions[0]).toMatchObject({ size: "600000", entryPriceE6: "100000000", source: "stored-read" });
  });
  it("a price that a floating-point number does not hold is given exactly", async () => {
    const w = world(), px = (1n << 53n) + 1n; w.trade(10, A.b58, PA.b58, alice.b58, PO.b58, oth.b58, 1n, px); w.acc.set(PA.b58, pfl(alice.bytes, [[A.bytes, 1n]])); await step(w); expect(w.fills(alice.b58).fills[0].priceE6).toBe(px.toString()); expect(entry(w)).toBe(px.toString());
  });
  it("one empty answer for a market closes nothing: until the next read there is no figure, then they are back", async () => {
    const w = await long(); w.data.apply(A.b58, null, 50); expect(w.pos(alice.b58).positions[0]).toMatchObject({ size: null, entryPriceE6: null }); w.data.apply(A.b58, { data: mkt(usd(100)), owner: core.b58 }, 60); expect(entry(w)).toBe("100000000");
  });
  it("a takeover that could not be read ends the proof of the two portfolios it names, of nobody else", async () => {
    const w = await long(); w.trade(11, A.b58, PB.b58, bob.b58, PV.b58, vic.b58, M1, usd(100)); await step(w); w.raw(30, [dex.b58, PB.b58, PO.b58, oth.b58, A.b58], le(15, M1)); await step(w, 20); expect(w.store.db.prepare("SELECT COUNT(*) c FROM lean_events WHERE kind='unresolved_fill' AND slot=30").get()).toEqual({ c: 1 });
    expect(entry(w)).toBe("100000000"); expect(entry(w, bob.b58)).toBeNull();
  });
  it("fills: throughSlot is not later than the last read that showed the market active, while a position is open: a clear is in no listing", async () => {
    const w = await long(); w.trade(20, B.b58, PB.b58, bob.b58, PV.b58, vic.b58, M1, usd(100)); w.all(); w.w.readAt = { slot: 12, acc: new Map(w.acc) }; await w.run(3); expect(w.x.ix.status().slot).toBe(20); const f = w.fills(alice.b58); expect(f.complete).toBe(true); expect(f.throughSlot).toBe(w.data.activity(A.b58).activeSlot); expect(f.throughSlot).toBeLessThan(20);
  });
});
const rndSide = (i: number) => ((i * 2654435761) % 7 < 4 ? "long" : "short");
