import { describe, expect, it } from "vitest";
import { foldFills, positionsOf, fillsOf, type FoldRow } from "../../src/lean/positions.js";
import { begun } from "./begun.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { Indexer } from "../../src/lean/live.js";
import { MAGIC, RW_PORTFOLIO_SIZE, RwLegOff, RwPflOff, SIDE } from "../../src/lean/layout.js";
import { encodeBase58 } from "../../src/lib/base58.js";
const key = (n: number) => { const b = new Uint8Array(32); b[0] = n; b[31] = n; return { bytes: b, b58: encodeBase58(b) }; };
const alice = key(1), P = key(2), M = key(3), P2 = key(5), bob = key(6);
const T = (sig: string, side: string, size: number, price: number, o: any = {}) => ({ tx_signature: sig, leg_index: 0, slab_address: M.b58, trader: alice.b58, side, size: String(size), price, fee: 0, is_liquidation: false, created_at: "2026-12-01T00:00:00.000Z", ...o }) as never;
const F = (sig: string, slot: number, o: any = {}, d: any = {}) => ({ signature: sig, ix_index: 0, inner_index: 1_000_000, kind: "fill", slab_address: M.b58, actor: alice.b58, subject: P.b58, amount: "1", slot, block_time: null, detail: { fill_ordinal: 0, fee_atoms: null, ...d }, ...o }) as never;
const pfl = (side: number, raw: bigint) => { const b = new Uint8Array(RW_PORTFOLIO_SIZE), v = new DataView(b.buffer); v.setUint32(0, MAGIC.PORTFOLIO, true); b.set(alice.bytes, RwPflOff.owner); const a = RwPflOff.headerSize; b[a + RwLegOff.active] = 1; b[a + RwLegOff.side] = side; b.set(M.bytes, a + RwLegOff.market); v.setBigUint64(a + RwLegOff.rawBasis, raw, true); return b; };
async function mk(tr: [string, string, number, number, number | null][], evs: never[] = []) {
  const store = new LocalLeanStore(":memory:"), d = store.deps(), data = new MarketData(store.db, {}, [], () => 1.7e12); await begun(store, [M.b58], [P.b58], alice.b58);
  await d.insertMarketRow({ slab_address: M.b58, status: "active", trading_fee_bps: 10 } as never);
  await d.insertTradeRows(tr.map(([s, side, q, p]) => T(s, side, q, p)));
  for (const [s, , , , slot] of tr) if (slot !== null) store.markSeen(s, slot);
  await d.insertLeanEvents([...tr.map(([s, , , , slot]) => F(s, slot ?? 0)), ...evs]);
  return { store, data };
}
const st = { slot: 1_000_000, complete: true };
const show = (l: string, x: unknown) => console.log(l, JSON.stringify(x));
const fills = (s: LocalLeanStore) => fillsOf(s, alice.b58, undefined, 100, st).fills.map((x) => ({ sig: x.sig, pnl: x.realizedPnlAtoms, why: x.realizedReason, fee: x.feeTakerAtoms }));
const pos = (s: LocalLeanStore, d: MarketData | null) => positionsOf(s, d, alice.b58, st).positions.map((p) => ({ size: p.size, side: p.side, entry: p.entryPriceE6, proof: p.proof }));

describe("rev593: each must be null, or right", () => {
  it("R1 a fill the decoder could not read (unresolved_fill names the portfolio)", async () => {
    // truth: buy 1@100, buy 1@200 (unresolved), sell 1@120 => avg 150, realised -30
    const { store } = await mk([["a", "long", 1e6, 100, 100], ["c", "short", 1e6, 120, 102]], [F("b", 101, { kind: "unresolved_fill", actor: null, subject: null }, { op: "TradeWithMatcher", portfolios: [P.b58] })]);
    show("R1", fills(store)); show("R1p", pos(store, null)); expect(fills(store)[0].pnl).toBeNull();
  });
  it("R2 a transaction given up on more than 24 h ago", async () => {
    const { store } = await mk([["a", "long", 1e6, 100, 100], ["c", "short", 1e6, 120, 102]]);
    store.setMeta("backfilled", "x"); store.setMeta("winddown_close_v2", "x"); store.setMeta("skipped:b", "null"); store.markSeen("b", 0);
    const now = 1.7e12; store.setMeta("lastSkip", String(now - 86_400_001));
    const ix = new Indexer({ store, rpc: async () => null, programs: { core: new Set() } as never, sources: [], pollMs: 1, now: () => now }); ix.lastPass = now;
    show("R2", { skipped: store.skipped(), complete: ix.complete(), f: fillsOf(store, alice.b58, undefined, 9, { slot: 999, complete: ix.complete() }).fills[0].realizedPnlAtoms });
    // the repro asked for complete() === false; complete() also gates the rolling 24 h volumes, for which a gap older than a day is over. What must not be proven is the fold:
    const f = fillsOf(store, alice.b58, undefined, 9, { slot: 999, complete: ix.complete() }), p = positionsOf(store, null, alice.b58, { slot: 1, complete: ix.complete() });
    expect(f.complete).toBe(false); expect(p.complete).toBe(false);
    for (const x of f.fills) { expect(x.realizedPnlAtoms).toBeNull(); expect(x.realizedReason).toMatch(/given up on/); }
  });
  it("R3 the wallet was the short side of a bilateral Op 11 trade: no row of its own", async () => {
    // truth: buy 1@100; sell 1@150 as the SELLER (row is bob's); buy 1@200; sell 1@210 => +10, shown +60
    const { store } = await mk([["a", "long", 1e6, 100, 100], ["c", "long", 1e6, 200, 102], ["d", "short", 1e6, 210, 103]], [F("b", 101, { actor: bob.b58, subject: P2.b58 }, { short_portfolio: P.b58, short_owner: alice.b58 })]);
    show("R3", fills(store)); expect(fills(store)[0].pnl).toBeNull();
  });
  it("R3b a wallet known only as the seller: an open position is an empty list, complete:true", async () => {
    const { store, data } = await mk([], [F("b", 101, { actor: bob.b58, subject: P2.b58 }, { short_portfolio: P.b58, short_owner: alice.b58 })]);
    data.saveSnapshot(P.b58, 150, pfl(SIDE.SHORT, 1_000_000n));
    const r = positionsOf(store, data, alice.b58, st); show("R3b", r); expect(r.positions.length).toBe(1);
  });
  it("R4 two same-side fills in one slot, one of them turns the position round: order changes entry and profit", () => {
    const mkr = (o: number[]) => { const base = (sig: string, side: any, size: number, price: number, slot: number): FoldRow => ({ market: "m", side, size: String(size), price, liquidation: false, kind: "trade", sig, ordinal: 0, slot, at: null }); const x = [base("x", "short", 1e6, 90, 5), base("y", "short", 1e6, 80, 5)]; const f = foldFills([base("o", "long", 1e6, 100, 1), ...o.map((i) => x[i])]).get("m")!; return { pos: String(f.pos), entry: String(f.cost / 1_000_000n), unsure: f.unsure, ever: f.everUnsure, pnl: [...f.realized.values()].map(String) }; };
    show("R4 xy", mkr([0, 1])); show("R4 yx", mkr([1, 0])); expect(mkr([0, 1]).ever).not.toBeNull();
  });
  it("R5 a doubt is dropped at flat for the ENTRY price (a peeked fill without slot)", async () => {
    // truth by time: a buy 1@100, b buy 1@120, c sell 1@110 (newest, peeked: no slot yet) => entry 110
    const { store, data } = await mk([["a", "long", 1e6, 100, 100], ["b", "long", 1e6, 120, 101], ["c", "short", 1e6, 110, null]]);
    data.saveSnapshot(P.b58, 150, pfl(SIDE.LONG, 1_000_000n));
    show("R5", pos(store, data)); expect(pos(store, data)[0].entry === null || pos(store, data)[0].entry === "110000000").toBe(true);
  });
  it("R6 an ADL cut the side: units on the leg are unchanged, contracts are not", async () => {
    const { store, data } = await mk([["a", "long", 1e6, 100, 100]], [F("l", 120, { kind: "liquidation", actor: bob.b58, subject: P2.b58, inner_index: 1_000_001 }, { mode: "broke" })]);
    data.saveSnapshot(P.b58, 150, pfl(SIDE.LONG, 1_000_000n)); // Core: rawBasis stays 1e6, oiLong/rawLong = 0.6 => 600000 contracts
    show("R6", pos(store, data)); expect(pos(store, data)[0].proof).not.toBe("chain-matched");
    await store.deps().insertTradeRows([T("z", "short", 600_000, 110)]); store.markSeen("z", 160); // closes everything on chain
    show("R6 after full close", pos(store, null)); for (const p of pos(store, null)) expect(p.entry).toBeNull();
  });
  it("R7 the wallet took over a position after the snapshot: the snapshot is neither dropped nor re-read", async () => {
    const ev = F("t", 160, { kind: "liquidation", actor: bob.b58, subject: P2.b58, inner_index: 1_000_001 }, { mode: "takeover", takeover_portfolio: P.b58, takeover_owner: alice.b58 });
    const { store, data } = await mk([["a", "long", 1e6, 100, 100]], [ev]);
    data.saveSnapshot(P.b58, 150, pfl(SIDE.LONG, 1_000_000n));
    const ix = new Indexer({ store, rpc: async () => null, programs: { core: new Set() } as never, sources: [], pollMs: 1, market: { data, dex: "d" } });
    (ix as any).touched({ unresolved: [], events: [ev] });
    show("R7", { dirty: [...(ix as any).dirty], snap: !!data.snapshot(P.b58), p: pos(store, data) }); expect(pos(store, data)[0].proof).not.toBe("chain-matched");
  });
  it("R8 one wallet, two portfolios in one market: hedge legs are netted", async () => {
    const { store } = await mk([["a", "long", 1e6, 100, 100]]);
    await store.deps().insertTradeRows([T("b", "short", 1e6, 120)]); store.markSeen("b", 101); await store.deps().insertLeanEvents([F("b", 101, { subject: P2.b58 }), F("open2", 1, { kind: "portfolio_open", slab_address: null, subject: P2.b58 })]);
    show("R8", { f: fills(store), p: pos(store, null) }); // the repro asked for null; folded per portfolio the right answer is known: both fills only opened, and there are two positions
    expect(fills(store).map((x) => x.pnl)).toEqual(["0", "0"]);
    expect(pos(store, null).map((p) => `${p.side} ${p.size} ${p.entry}`).sort()).toEqual(["long 1000000 100000000", "short 1000000 120000000"]);
  });
  it("R9 Core rounds a loss up; the fold rounds it to 0", async () => {
    const { store } = await mk([["a", "long", 3, 1, 100], ["b", "short", 3, 0.9, 101]]);
    show("R9", fills(store)); expect(fills(store)[0].pnl).toBe("-1");
  });
  it("R10 taker closes free, maker opens and pays 2 atoms at the mark: shown as 1 + 1", async () => {
    // Core: fee at the MARK on opened contracts. mark 1.000001: ceil(1000*1000001/1e6)=1001 -> ceil(1001*10/1e4)=2 for the maker, 0 for the closing taker
    const { store } = await mk([["a", "long", 1000, 1, 100]]);
    await store.deps().insertTradeRows([T("b", "short", 1000, 1)]); store.markSeen("b", 101); await store.deps().insertLeanEvents([F("b", 101, {}, { fee_atoms: "2" })]);
    show("R10", fills(store)[0]); expect(fills(store)[0].fee).not.toBe("1");
  });
  it("R11 a liquidation row as the decoder writes it (side = the victim's side)", () => {
    const b = (sig: string, side: any, liq: boolean, slot: number, size: number): FoldRow => ({ market: "m", side, size: String(size), price: 100, liquidation: liq, kind: "trade", sig, ordinal: 0, slot, at: null });
    const f = foldFills([b("a", "long", false, 1, 2e6), b("l", "long", true, 2, 1e6)]).get("m")!; show("R11", { broken: f.broken, pos: String(f.pos) }); expect(f.broken).toBeNull();
  });
  it("R12 average entry is a floor, nothing says so", async () => {
    const { store } = await mk([["a", "long", 1, 1, 100], ["b", "long", 2, 1.000001, 101]]);
    show("R12 (true 1000000.667)", pos(store, null));
    const p = positionsOf(store, null, alice.b58, st).positions[0]; expect(p.entryPriceE6).toBe("1000000"); expect(p.entryRounded).toBe(true); expect(p.entryExact).toEqual({ num: "3000002", den: "3" });
  });
  it("hand derivation: Core settle vs fold", () => {
    // Settle.settle: won=floor(units*dK/(1e6*1e4)), lost=ceil; dK = dMark*1e4; trades at the mark, no funding
    const up = (a: bigint, d: bigint) => (a + d - 1n) / d, D = 10_000_000_000n;
    const settle = (u: bigint, from: bigint, to: bigint) => (to >= from ? (u * (to - from) * 10_000n) / D : -up(u * (from - to) * 10_000n, D));
    const cum = settle(1_000_000n, 100_000_000n, 110_000_000n) + settle(2_000_000n, 110_000_000n, 120_000_000n) + settle(1_500_000n, 120_000_000n, 90_000_000n);
    show("core cumulative after a,b,c,d", String(cum)); expect(cum).toBe(7_500_000n - 22_500_000n);
  });
  it("perf: one trader with many fills in a 100k-trade database", async () => {
    for (const n of [2_000, 20_000, 100_000]) {
      const store = new LocalLeanStore(":memory:"), d = store.deps(); await begun(store, [M.b58], [P.b58], alice.b58); store.db.exec("BEGIN");
      for (let i = 0; i < n; i++) { await d.insertTradeRows([T(`s${i}`, i % 2 ? "short" : "long", 1000, 100)]); store.markSeen(`s${i}`, i + 1); await d.insertLeanEvents([F(`s${i}`, i + 1)]); }
      store.db.exec("COMMIT; ANALYZE");
      const best = (f: () => void) => { let b = 1e9; for (let k = 0; k < 4; k++) { const t = performance.now(); f(); b = Math.min(b, performance.now() - t); } return Math.round(b); };
      show("perf", { n, positionsMs: best(() => positionsOf(store, null, alice.b58, st)), fillsMs: best(() => fillsOf(store, alice.b58, undefined, 100, st)) });
    }
  }, 120_000);
});
