/** Every guard of positions.ts: each case shows a number only when it is Core's, else null with a reason. */
import http from "node:http";
import { describe, expect, it } from "vitest";
import { createApi } from "../../src/lean/api.js";
import { Indexer } from "../../src/lean/live.js";
import { MAGIC, RW_MARKET_SIZE, RW_PORTFOLIO_SIZE, RwLegOff, RwMktOff, RwPflOff, SIDE } from "../../src/lean/layout.js";
import { begun } from "./begun.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { MAX_FOLD, MAX_PORTFOLIOS, REALIZED_BASIS, fillsOf, foldFills, foldOne, positionsOf, type FoldRow } from "../../src/lean/positions.js";
import { exactPrice } from "../../src/lean/proof.js";
import { encodeBase58 } from "../../src/lib/base58.js";

const key = (n: number) => { const b = new Uint8Array(32); b[0] = n; b[31] = n; return { bytes: b, b58: encodeBase58(b) }; };
const alice = key(1), P = key(2), M = key(3), N = key(4), P2 = key(5), bob = key(6);
const ok = { slot: 1_000_000, complete: true };
const pfl = (side: number, raw: bigint, owner = alice.bytes) => { const b = new Uint8Array(RW_PORTFOLIO_SIZE), v = new DataView(b.buffer), a = RwPflOff.headerSize; v.setUint32(0, MAGIC.PORTFOLIO, true); b.set(owner, RwPflOff.owner); if (raw) { b[a + RwLegOff.active] = 1; b[a + RwLegOff.side] = side; b.set(M.bytes, a + RwLegOff.market); v.setBigUint64(a + RwLegOff.rawBasis, raw, true); } return b; };

/** an RW market account with this status byte (0 active, 1 winding down, 2 resolved); no mark, so no price sample */
const market = (status = 0) => { const b = new Uint8Array(RW_MARKET_SIZE); new DataView(b.buffer).setUint32(0, MAGIC.MARKET, true); b[RwMktOff.status] = status; return { data: b, owner: "core" }; };
const LATER = 1_000_000_000; // the slot of the market read: after everything in the test

class World {
  store = new LocalLeanStore(":memory:"); d = this.store.deps(); data = new MarketData(this.store.db, {}, [], () => 1.7e12);
  static async make() { const w = new World(); await begun(w.store, [M.b58, N.b58], [P.b58], alice.b58); await w.d.insertMarketRow({ slab_address: M.b58, status: "active", trading_fee_bps: 10 } as never); for (const m of [M, N]) w.data.apply(m.b58, market(), LATER); return w; }
  async event(sig: string, slot: number, kind: string, o: Record<string, unknown> = {}, detail: Record<string, unknown> = {}) { await this.d.insertLeanEvents([{ signature: sig, ix_index: 0, inner_index: kind === "fill" || kind === "liquidation" ? 1_000_000 : -1, kind, slab_address: M.b58, actor: null, subject: null, amount: null, slot, block_time: null, detail, ...o } as never]); }
  async row(sig: string, slot: number | null, side: string, size: string | null, price: number | null, o: Record<string, unknown> = {}) { await this.d.insertTradeRows([{ tx_signature: sig, leg_index: 0, slab_address: M.b58, trader: alice.b58, side, size, price, fee: 0, is_liquidation: false, created_at: new Date(1.7e12 + (slot ?? 9999) * 400).toISOString(), ...o } as never]); if (slot !== null) this.store.markSeen(sig, slot); }
  async fill(sig: string, slot: number, side: string, size: string | null, price: number | null, detail: Record<string, unknown> = {}, pf = P.b58, market = M.b58) {
    await this.row(sig, slot, side, size, price, { slab_address: market }); await this.event(sig, slot, "fill", { actor: alice.b58, subject: pf, slab_address: market }, { fill_ordinal: 0, fee_atoms: null, ...detail });
  }
  /** as decodeRewrite.ts closedPosition writes it: the row carries the victim's side */
  async close(sig: string, slot: number, mode: string, side: string, size: string, detail: Record<string, unknown> = {}) { await this.row(sig, slot, side, size, 90, { is_liquidation: true, leg_index: 1000 }); await this.event(sig, slot, "liquidation", { actor: alice.b58, subject: P.b58 }, { mode, ...detail }); }
  snap(slot: number, side: number, raw: bigint, owner = alice.bytes, pf = P.b58) { this.data.saveSnapshot(pf, slot, pfl(side, raw, owner)); }
  fills(status = ok, data: MarketData | null = null) { return Object.fromEntries(fillsOf(this.store, alice.b58, undefined, 1000, status, data).fills.map((f) => [f.sig, f])); }
  pnl(sig: string) { return this.fills()[sig].realizedPnlAtoms; }
  pos(data: MarketData | null = this.data) { return positionsOf(this.store, data, alice.b58, ok).positions; }
}
const row = (sig: string, slot: number, side: "long" | "short", size: string | null, price: number | null, o: Partial<FoldRow> = {}): FoldRow => ({ market: "m", side, size, price, liquidation: false, kind: "trade", sig, ordinal: 0, slot, at: null, ...o });

describe("arithmetic", () => {
  it("random histories agree with an exact fraction kept separately, rounded as Core rounds (gain down, loss up)", () => {
    let s = 7; const rnd = (n: number) => (s = (s * 48271) % 2147483647) % n;
    let rounded = 0, turned = 0;
    for (let t = 0; t < 300; t++) {
      const rows: FoldRow[] = []; let pos = 0n, num = 0n, den = 1n; const want: string[] = []; // average entry = num / den
      for (let i = 0; i < 25; i++) {
        const long = rnd(2) === 1, q = BigInt(1 + rnd(9)), p = BigInt(1 + rnd(3_000_000)), d = long ? q : -q, held = pos < 0n ? -pos : pos;
        rows.push(row(`s${i}`, i + 1, long ? "long" : "short", String(q), Number(p) / 1e6));
        if (pos === 0n) { num = p; den = 1n; want.push("0"); }
        else if (pos > 0n === long) { num = num * held + p * q * den; den *= held + q; want.push("0"); }
        else {
          const c = q < held ? q : held, n = (p * den - num) * c * (pos > 0n ? 1n : -1n), dd = den * 1_000_000n;
          let r = n / dd; if (n % dd !== 0n) { rounded++; if (n < 0n) r -= 1n; }
          want.push(String(r)); if (q > held) { num = p; den = 1n; turned++; }
        }
        pos += d;
      }
      const f = foldOne(rows);
      expect(rows.map((r) => String(f.realized.get(r)))).toEqual(want);
      expect(f.pos).toBe(pos);
      if (pos !== 0n) expect(f.cost * den).toBe(num * (pos < 0n ? -pos : pos) * f.costDen);
    }
    expect(rounded).toBeGreaterThan(1000); expect(turned).toBeGreaterThan(500);
  });
  it("a rounded figure says so; an exact one does not", async () => {
    const w = await World.make();
    await w.fill("a", 1, "long", "9", 1); await w.fill("b", 2, "short", "3", 1.1); await w.fill("c", 3, "short", "3", 0.9); await w.fill("d", 4, "long", "1000000", 2);
    const f = w.fills();
    expect([f.b.realizedPnlAtoms, f.b.realizedRounded]).toEqual(["0", true]); expect([f.c.realizedPnlAtoms, f.c.realizedRounded]).toEqual(["-1", true]); expect([f.a.realizedPnlAtoms, f.a.realizedRounded]).toEqual(["0", false]);
    expect(fillsOf(w.store, alice.b58, undefined, 9, ok).realizedBasis).toBe(REALIZED_BASIS); expect(REALIZED_BASIS).toMatch(/gross-from-fills.*excludes/);
  });
  it("an entry that is a whole number is not marked rounded; one that is not is rounded down and given exactly", async () => {
    const w = await World.make(); await w.fill("a", 1, "long", "1", 1); await w.fill("b", 2, "long", "1", 1.000002);
    expect(w.pos()[0]).toMatchObject({ entryPriceE6: "1000001", entryRounded: false, entryExact: { num: "1000001", den: "1" } });
    await w.fill("c", 3, "long", "1", 1.000003);
    expect(w.pos()[0]).toMatchObject({ entryPriceE6: "1000001", entryRounded: true, entryExact: { num: "3000005", den: "3" } });
  });
  it("an average whose exact form grows without end is given up on, not rounded", () => {
    const rows: FoldRow[] = []; let s = 11; const rnd = (n: number) => (s = (s * 48271) % 2147483647) % n;
    for (let i = 0; i < 400; i++) rows.push(row(`s${i}`, i + 1, i % 2 ? "short" : "long", String(i ? 1_000_003 + rnd(99_991) * 2 : 1e9), 1 + rnd(1e6) / 1e6));
    const f = foldOne(rows); expect(f.unsure).toMatch(/too many digits/); expect(f.realized.get(rows[399])).toBeNull(); expect(f.realized.get(rows[1])).not.toBeNull();
  });
});

describe("rows that cannot be used", () => {
  it.each([["no size", null, 100], ["size 0", "0", 100], ["no price", "1000000", null]])("%s: nothing from there on is proven, what came before stays", async (_n, size, price) => {
    const w = await World.make();
    await w.fill("a", 1, "long", "2000000", 100); await w.fill("b", 2, "short", "1000000", 110); await w.fill("x", 3, "long", size, price); await w.fill("c", 4, "short", "1000000", 120);
    expect(w.pnl("b")).toBe("10000000"); expect(w.pnl("x")).toBeNull(); expect(w.pnl("c")).toBeNull(); expect(w.fills().c.realizedReason).toMatch(/without a/);
    expect(w.pos()[0]).toMatchObject({ entryPriceE6: null, size: null, proof: "unknown" });
  });
  it("a trade row without its event, or an event without its row: the portfolio's market is not proven", async () => {
    const w = await World.make(); await w.fill("a", 1, "long", "1000000", 100); await w.fill("b", 3, "short", "1000000", 120);
    expect(w.pnl("b")).toBe("20000000");
    await w.event("lost", 2, "fill", { actor: alice.b58, subject: P.b58 }, { fill_ordinal: 0 }); expect(w.pnl("b")).toBeNull();
    const v = await World.make(); await v.fill("a", 1, "long", "1000000", 100); await v.row("lost", 2, "long", "1000000", 200); await v.fill("b", 3, "short", "1000000", 120); expect(v.pnl("b")).toBeNull();
  });
});

describe("order inside a slot", () => {
  const base = row("o", 1, "long", "1000000", 100);
  it("opposite fills, and same-side fills that turn the position round, are a doubt for the rows of that slot and until flat", () => {
    for (const g of [[row("x", 5, "short", "1000000", 90), row("y", 5, "short", "1000000", 80)], [row("x", 5, "long", "1000000", 90), row("y", 5, "short", "500000", 80)]]) {
      const later = row("z", 6, "short", "100", 70), f = foldOne([base, ...g, later]);
      expect(f.realized.get(base)).toBe(0n); for (const r of [...g, later]) { expect(f.realized.get(r)).toBeNull(); expect(f.results.get(r)!.reason).toMatch(/order is not known/); }
      expect(f.unsure).toMatch(/order is not known/);
    }
  });
  it("adds only, or reduces that cannot close more than there is, are free of the order", () => {
    const x = row("x", 5, "short", "400000", 90), y = row("y", 5, "short", "600000", 110), f = foldOne([base, x, y]);
    expect(f.everUnsure).toBeNull(); expect(f.realized.get(x)).toBe(-4_000_000n); expect(f.realized.get(y)).toBe(6_000_000n); expect(f.pos).toBe(0n);
    expect(foldOne([base, row("x", 5, "long", "1", 90), row("y", 5, "long", "2", 80)]).everUnsure).toBeNull();
  });
  it("the position after a doubt is proven again once it was flat, or turned round alone in its slot", () => {
    const a = row("a", 5, "long", "10", 1), b = row("b", 5, "short", "4", 2), c = row("c", 6, "short", "6", 3), d = row("d", 7, "long", "8", 2), e = row("e", 8, "short", "8", 3);
    const f = foldOne([a, b, c, d, e]); expect([c, d, e].map((r) => f.realized.get(r))).toEqual([null, 0n, 8n]); // 1 dollar x 8 millionths = 8 atoms
    const t = foldOne([a, b, row("c", 6, "short", "10", 3)]); expect(t.unsure).toBeNull(); expect(t.pos).toBe(-4n); expect(t.cost / t.costDen).toBe(12_000_000n); expect(t.everUnsure).not.toBeNull();
  });
  it("a liquidation or a clear next to a fill of another transaction in one slot ends the proof", () => {
    expect(foldOne([base, row("x", 5, "short", "900000", 90), row("l", 5, "long", "900000", 90, { liquidation: true })]).broken).toMatch(/order is not known/);
    expect(foldOne([base, row("x", 5, "short", "1", 90), row("l", 5, "long", null, null, { kind: "settlement" })]).broken).toMatch(/order is not known/);
  });
  it("a slot-less row blocks the whole market, also after the position was flat", () => {
    const f = foldOne([row("a", 1, "long", "1000000", 100), row("b", 2, "short", "1000000", 120), { ...row("c", 3, "long", "5", 9), slot: null }]);
    expect(f.broken).toMatch(/slot is not known/); expect([...f.realized.values()].every((x) => x === null)).toBe(true);
  });
});

describe("what ends the proof", () => {
  const opened = async () => { const w = await World.make(); await w.fill("a", 100, "long", "2000000", 100); await w.fill("b", 101, "short", "1000000", 110); return w; };
  const after = async (w: World, why: RegExp) => { // a and b came before it and stay; c came after it
    await w.fill("c", 200, "short", "500000", 120); expect(w.pnl("b")).toBe("10000000"); expect(w.pnl("c")).toBeNull(); expect(w.fills().c.realizedReason).toMatch(why);
    const p = w.pos()[0]; expect(p).toMatchObject({ entryPriceE6: null, proof: "unknown" }); expect(p.reason).toMatch(why); return p;
  };
  it("nothing in the way: proven", async () => { const w = await opened(); await w.fill("c", 200, "short", "500000", 120); expect(w.pnl("c")).toBe("10000000"); expect(w.pos()[0].entryPriceE6).toBe("100000000"); });
  it("a liquidation of anybody in the market (ADL): also the size of the chain's units is not shown", async () => {
    const w = await opened(); await w.event("l", 150, "liquidation", { actor: bob.b58, subject: P2.b58 }, { mode: "broke" }); w.snap(300, SIDE.LONG, 500_000n);
    expect(await after(w, /ADL/)).toMatchObject({ side: "long", size: null, source: "stored-read", readSlot: 300 });
  });
  it("a takeover between two others cuts nobody; one BY this portfolio adds a position the fills do not have", async () => {
    const w = await opened(); await w.event("t", 150, "liquidation", { actor: bob.b58, subject: P2.b58 }, { mode: "takeover", takeover_portfolio: key(9).b58 });
    await w.fill("c", 200, "short", "500000", 120); expect(w.pnl("c")).toBe("10000000");
    const v = await opened(); await v.event("t", 150, "liquidation", { actor: bob.b58, subject: P2.b58 }, { mode: "takeover", takeover_portfolio: P.b58, takeover_owner: alice.b58 }); v.snap(300, SIDE.LONG, 900_000n);
    expect(await after(v, /took over/)).toMatchObject({ size: "900000", source: "stored-read", readSlot: 300 }); // no side was cut: the chain's size is good
  });
  it("part of this position taken over by somebody: the average stays, the takeover itself has no figure", async () => {
    const w = await opened(); await w.close("t", 150, "takeover", "long", "400000", { takeover_portfolio: P2.b58 });
    expect(w.fills().t).toMatchObject({ realizedPnlAtoms: null, feeAtoms: null, feeTakerAtoms: null, side: "long" }); expect(w.fills().t.realizedReason).toMatch(/takeover/);
    expect(w.pos()[0]).toMatchObject({ size: "600000", entryPriceE6: "100000000", source: "fills" });
    w.snap(150, SIDE.LONG, 600_000n); expect(w.pos()[0]).toMatchObject({ size: "600000", source: "stored-read", readSlot: 150 });
  });
  it("this portfolio's own liquidation (mode broke) is an ADL for the market", async () => { const w = await opened(); await w.close("l", 150, "broke", "long", "400000"); await after(w, /ADL/); });
  it.each([
    ["names the portfolio", { op: "Trade", portfolios: [P.b58] }, M.b58, true], ["names nobody", { op: "Trade" }, M.b58, true], ["names the portfolio, market unknown", { op: "Trade", portfolios: [P.b58] }, null, true],
    ["a Liquidate of somebody else", { op: "Liquidate", portfolios: [P2.b58] }, M.b58, true],
    ["a trade of others", { op: "Trade", portfolios: [P2.b58] }, M.b58, false], ["another market", { op: "Trade", portfolios: [P.b58] }, N.b58, false],
  ])("unread transaction: %s", async (_n, detail, slab, ends) => {
    const w = await opened(); await w.event("u", 150, "unresolved_fill", { slab_address: slab }, detail);
    if (ends) await after(w, /could not be read/); else { await w.fill("c", 200, "short", "500000", 120); expect(w.pnl("c")).toBe("10000000"); }
  });
  it.each([
    ["the seller of an Op 11 trade", "fill", { short_portfolio: P.b58, short_owner: alice.b58 }], ["the maker of a matcher trade", "fill", { lp_portfolio: P.b58 }],
    ["the LP of a RiskController split", "rc_split", { lp_portfolio: P.b58 }],
  ])("%s", async (_n, kind, detail) => { const w = await opened(); await w.event("o", 150, kind, { actor: bob.b58, subject: P2.b58 }, detail); await after(w, /seller or the maker/); });
  it("a RiskController drain of this portfolio", async () => { const w = await opened(); await w.event("o", 150, "rc_drain", { subject: P.b58 }); await after(w, /RiskController/); });
  it("its own Op 11 buys name it as the long side: still proven", async () => { const w = await World.make(); await w.fill("a", 1, "long", "1000000", 100, { long_portfolio: P.b58, short_portfolio: P2.b58 }); expect(w.pos()[0].entryPriceE6).toBe("100000000"); });
  it("a cleared leg ends the position, with or without a chain read; the close has no figure", async () => {
    for (const kind of ["dead_leg_cleared", "resolved_claim"]) { const w = await opened(); await w.event("z", 160, kind, { subject: P.b58, actor: null }); expect(w.pos(null)).toEqual([]); expect(w.pnl("b")).toBe("10000000"); }
    const w = await opened(); await w.row("z", 160, "short", "1000000", null, { kind: "wind_down_close", leg_index: 100_000 }); await w.event("z", 160, "dead_leg_cleared", { subject: P.b58, actor: alice.b58 });
    expect(w.pos(null)).toEqual([]); expect(w.fills().z).toMatchObject({ realizedPnlAtoms: null, feeTakerAtoms: null }); expect(w.fills().z.realizedReason).toMatch(/wind-down/);
    const u = await opened(); await u.event("u", 150, "unresolved_fill", {}, { op: "Trade", portfolios: [P.b58] }); expect(u.pos(null)).toHaveLength(1); await u.event("z", 160, "dead_leg_cleared", { subject: P.b58 }); expect(u.pos(null)).toEqual([]);
  });
});

describe("the edges of the guards", () => {
  it("a liquidation larger than the position is not explained by the fills", () => {
    const f = foldOne([row("a", 1, "long", "5", 1), row("l", 2, "long", "6", 1, { liquidation: true }), row("b", 3, "long", "1", 1)]);
    expect(f.broken).toMatch(/not explain/); expect([...f.realized.values()]).toEqual([0n, null, null]);
  });
  it("what ends the proof counts for the fills of its own slot, and the earliest of several counts", async () => {
    const w = await World.make(); await w.fill("a", 100, "long", "2000000", 100); await w.fill("b", 150, "short", "1000000", 110); await w.fill("c", 200, "short", "500000", 120);
    await w.event("u", 200, "unresolved_fill", {}, { op: "Trade", portfolios: [P.b58] }); expect([w.pnl("b"), w.pnl("c")]).toEqual(["10000000", null]);
    await w.event("d", 150, "rc_drain", { subject: P.b58 }); expect([w.pnl("a"), w.pnl("b"), w.pnl("c")]).toEqual(["0", null, null]);
    const v = await World.make(); await v.fill("a", 100, "long", "2000000", 100); await v.fill("b", 150, "short", "1000000", 110); await v.event("d", 150, "rc_drain", { subject: P.b58 }); await v.event("u", 200, "unresolved_fill", {}, { op: "Trade", portfolios: [P.b58] }); expect(v.pnl("b")).toBeNull();
  });
  it("after a clear a flat chain read agrees with the fills", async () => {
    const w = await World.make(); await w.fill("a", 1, "long", "2000000", 100); await w.fill("b", 2, "short", "1000000", 110); await w.event("z", 3, "dead_leg_cleared", { subject: P.b58 }); w.snap(9, SIDE.LONG, 0n);
    expect(w.fills(ok, w.data).b.realizedPnlAtoms).toBe("10000000");
  });
  it("the taker's fee is not given when it is not known what the fill closed", async () => {
    const w = await World.make(); await w.fill("a", 1, "long", "1000", 1); await w.event("u", 2, "unresolved_fill", {}, { op: "Trade", portfolios: [P.b58] }); await w.fill("x", 3, "long", "1000", 1, { fee_atoms: "2", mark_price_e6: "1000000" });
    expect(w.fills().x.feeTakerAtoms).toBeNull(); expect(w.fills().x.feeReason).toMatch(/not known/);
  });
  it("a wallet known only as the taker of a takeover has its position listed", async () => {
    const w = await World.make(); await w.event("t", 5, "liquidation", { actor: bob.b58, subject: P2.b58 }, { mode: "takeover", takeover_portfolio: P.b58, takeover_owner: alice.b58 });
    expect(w.pos()).toHaveLength(1); w.snap(6, SIDE.LONG, 9n); expect(w.pos()[0]).toMatchObject({ side: "long", size: "9", entryPriceE6: null });
  });
  it("the chain's units are not shown as contracts after a liquidation that could not be read, nor for a leg without any history in a market that had one", async () => {
    const w = await World.make(); await w.fill("a", 1, "long", "1000", 1); await w.event("u", 2, "unresolved_fill", {}, { op: "Liquidate", portfolios: [P2.b58] }); w.snap(9, SIDE.LONG, 1000n); expect(w.pos()[0]).toMatchObject({ side: "long", size: null });
    const none = async (kind: string, detail: Record<string, unknown>) => { const v = await World.make(); await v.event("o", 1, "portfolio_open", { slab_address: null, actor: alice.b58, subject: P.b58 }); await v.event("l", 2, kind, { actor: bob.b58, subject: P2.b58 }, detail); v.snap(9, SIDE.LONG, 1000n); return v.pos()[0]; };
    expect(await none("liquidation", { mode: "broke" })).toMatchObject({ side: "long", size: null }); expect(await none("unresolved_fill", { op: "Liquidate", portfolios: [P2.b58] })).toMatchObject({ side: "long", size: null });
  });
});

describe("the chain read", () => {
  it("of another owner proves nothing", async () => { const w = await World.make(); await w.fill("a", 1, "long", "1000000", 100); w.snap(5, SIDE.LONG, 1_000_000n, bob.bytes); expect(w.pos()[0]).toMatchObject({ proof: "fold-only", source: "fills", readSlot: null }); });
  it("that is older than the last thing that moved the portfolio does not count", async () => { const w = await World.make(); await w.fill("a", 10, "long", "1000000", 100); w.snap(9, SIDE.LONG, 1_000_000n); expect(w.pos()[0]).toMatchObject({ source: "fills", readSlot: null }); w.snap(10, SIDE.LONG, 1_000_000n); expect(w.pos()[0]).toMatchObject({ source: "stored-read", readSlot: 10 }); });
  it("that disagrees takes the proof away from the fills as well; a flat one lists nothing", async () => {
    const w = await World.make(); await w.fill("a", 1, "long", "1000000", 100); await w.fill("b", 2, "short", "400000", 110); w.snap(5, SIDE.SHORT, 600_000n);
    expect(w.pos()[0]).toMatchObject({ side: "short", size: "600000", entryPriceE6: null }); expect(w.fills(ok, w.data).b.realizedPnlAtoms).toBeNull(); expect(w.fills(ok, w.data).b.realizedReason).toMatch(/do not add up/);
    w.snap(5, SIDE.LONG, 600_000n); expect(w.fills(ok, w.data).b.realizedPnlAtoms).toBe("4000000");
    w.snap(6, SIDE.LONG, 0n); expect(w.pos()).toEqual([]);
  });
  it("shows a leg of a portfolio that has no fill, found by its opening", async () => { const w = await World.make(); await w.event("o", 1, "portfolio_open", { slab_address: null, actor: alice.b58, subject: P.b58 }); w.snap(5, SIDE.SHORT, 7n); expect(w.pos()[0]).toMatchObject({ portfolio: P.b58, side: "short", size: "7", entryPriceE6: null }); });
  it("is dropped and read again after a takeover, on both sides, and after a split", async () => {
    const w = await World.make(), ix = new Indexer({ store: w.store, rpc: async () => null, programs: { core: new Set() } as never, sources: [], pollMs: 1, market: { data: w.data, dex: "d" } });
    for (const [kind, detail] of [["liquidation", { takeover_portfolio: P2.b58 }], ["rc_split", { lp_portfolio: P2.b58 }]] as const) {
      w.snap(5, SIDE.LONG, 1n); w.snap(5, SIDE.LONG, 1n, bob.bytes, P2.b58); (ix as any).dirty.clear();
      (ix as any).touched({ unresolved: [], events: [{ kind, subject: P.b58, detail }] });
      expect([...(ix as any).dirty].sort()).toEqual([P.b58, P2.b58].sort()); expect(w.data.snapshot(P.b58)).toBeNull(); expect(w.data.snapshot(P2.b58)).toBeNull();
    }
  });
});

describe("the taker's fee: Core's rate at the mark on what is opened, nothing on what is closed", () => {
  const fee = async (before: [string, string] | null, side: string, size: string, atoms: string, mark?: string) => { const w = await World.make(); if (before) await w.fill("o", 1, before[0], before[1], 1); await w.fill("x", 2, side, size, 1, { fee_atoms: atoms, ...(mark ? { mark_price_e6: mark } : {}) }); return w.fills().x; };
  it("opens the whole size: the mark counts, not the price", async () => { expect((await fee(null, "long", "1000", "4", "1000001")).feeTakerAtoms).toBe("2"); expect((await fee(null, "long", "1000", "2", "1000000")).feeTakerAtoms).toBe("1"); });
  it("closes only: 0, whoever paid the rest", async () => expect((await fee(["long", "1000"], "short", "1000", "2", "1000001")).feeTakerAtoms).toBe("0"));
  it("turns round: the part that opens", async () => expect((await fee(["long", "1000000"], "short", "3000000", "4000", "1000000")).feeTakerAtoms).toBe("2000"));
  it("without the mark, or when the measured fee does not fit: null", async () => {
    for (const x of [await fee(null, "long", "1000", "2"), await fee(null, "long", "1000", "1", "2000000"), await fee(null, "long", "1000", "9", "1000000")]) { expect(x.feeTakerAtoms).toBeNull(); expect(x.feeReason).toMatch(/not provable/); }
  });
});

describe("the whole history", () => {
  it("a transaction that was given up on takes every figure away, for good", async () => {
    const w = await World.make(); await w.fill("a", 1, "long", "1000000", 100); w.snap(5, SIDE.LONG, 1_000_000n); w.store.setMeta("skipped:x", "gone");
    const r = positionsOf(w.store, w.data, alice.b58, ok); expect(r).toMatchObject({ complete: false }); expect(r.reason).toMatch(/given up on/); expect(r.positions[0]).toMatchObject({ entryPriceE6: null, size: null, reason: r.reason }); expect(w.pnl("a")).toBeNull();
  });
  it("more fills than are folded: every figure null, the list still served, complete false; the market filter reaches older fills", async () => {
    const w = await World.make(); w.store.db.exec("BEGIN"); await w.fill("n1", 1, "long", "1000000", 100, {}, P.b58, N.b58); await w.fill("n2", 2, "short", "1000000", 101, {}, P.b58, N.b58);
    for (let i = 0; i <= MAX_FOLD; i++) await w.fill(`s${i}`, i + 3, "long", "1", 1); w.store.db.exec("COMMIT");
    const f = fillsOf(w.store, alice.b58, undefined, 3, ok); expect(f.complete).toBe(false); expect(f.fills.map((x) => x.sig)).toEqual([MAX_FOLD, MAX_FOLD - 1, MAX_FOLD - 2].map((i) => `s${i}`)); expect(f.fills[0]).toMatchObject({ realizedPnlAtoms: null, portfolio: P.b58 }); expect(f.fills[0].realizedReason).toMatch(/more fills/);
    w.snap(9999, SIDE.LONG, 2001n); const p = positionsOf(w.store, w.data, alice.b58, ok); expect(p.complete).toBe(false); expect(p.positions[0]).toMatchObject({ entryPriceE6: null, size: "2001" }); expect(p.positions[0].reason).toMatch(/more fills/);
    expect(fillsOf(w.store, alice.b58, N.b58, 9, ok).fills.map((x) => x.realizedPnlAtoms)).toEqual(["1000000", "0"]);
  });
  it("more portfolios than are looked at: says so instead of an empty list", async () => { const w = await World.make(); for (let i = 0; i <= MAX_PORTFOLIOS; i++) await w.event(`o${i}`, 1, "portfolio_open", { slab_address: null, actor: alice.b58, subject: `pf${i}` }); const r = positionsOf(w.store, w.data, alice.b58, ok); expect(r.complete).toBe(false); expect(r.reason).toMatch(/more portfolios/); });
  it("100k fills of one wallet: the work of an answer does not grow with them (measured 46 ms at most; the bound leaves room for a slow CI machine)", async () => {
    const w = await World.make(); w.store.db.exec("BEGIN"); for (let i = 0; i < 100_000; i++) await w.fill(`s${i}`, i + 1, i % 2 ? "short" : "long", "1000", 100); w.store.db.exec("COMMIT");
    const best = (f: () => unknown) => { let b = 1e9; for (let k = 0; k < 4; k++) { const t = performance.now(); f(); b = Math.min(b, performance.now() - t); } return b; };
    expect(best(() => fillsOf(w.store, alice.b58, undefined, 1000, ok))).toBeLessThan(250); expect(best(() => positionsOf(w.store, w.data, alice.b58, ok))).toBeLessThan(250);
  }, 60_000);
  it("rows without a portfolio are keyed by market", () => expect([...foldFills([row("a", 1, "long", "1", 1), row("b", 2, "long", "1", 1, { portfolio: "p" })]).keys()]).toEqual(["m", "p|m"]));
});

/** proof.ts, one requirement at a time, on a store written by hand (each case is one that a mutation of the gate survived before) */
describe("the gate, one requirement at a time", () => {
  const at = (w: World, st: { slot: number; complete: boolean; unread?: number | null }) => ({ p: positionsOf(w.store, w.data, alice.b58, st), f: fillsOf(w.store, alice.b58, undefined, 99, st, w.data) });
  /** a store without the creation of M, or without the opening of P */
  const bare = async (o: { market?: boolean; open?: number }) => { const w = new World(); for (const m of [M, N]) w.data.apply(m.b58, market(), LATER); await begun(w.store, o.market ? [M.b58] : [], [], alice.b58); if (o.open) await w.event("open", o.open, "portfolio_open", { slab_address: null, subject: P.b58, actor: alice.b58 }); return w; };
  it("a move after the slot that is read: nothing from it on", async () => {
    const w = await World.make(); await w.fill("a", 5, "long", "1000000", 100); await w.fill("b", 9, "long", "1000000", 200); w.snap(20, SIDE.LONG, 2_000_000n);
    const r = at(w, { slot: 7, complete: true, unread: null }); expect(r.p.positions[0]).toMatchObject({ entryPriceE6: null, size: null }); expect(r.p.positions[0].reason).toMatch(/not read everything up to/); expect(r.f.fills.map((x) => x.realizedPnlAtoms)).toEqual([null, "0"]);
    await w.close("l", 10, "broke", "long", "500000"); expect(at(w, { slot: 7, complete: true, unread: null }).f.fills[0].size).toBeNull(); expect(at(w, { slot: 10, complete: true, unread: null }).f.fills[0].size).toBe("500000");
  });
  it("a known transaction that is not read may have cut a side: no units as contracts after it", async () => {
    const w = await World.make(); await w.fill("a", 5, "long", "1000000", 100); w.snap(50, SIDE.LONG, 1_000_000n); expect(at(w, { slot: 60, complete: true, unread: 20 }).p.positions[0]).toMatchObject({ entryPriceE6: null, size: null }); expect(at(w, { slot: 60, complete: true, unread: null }).p.positions[0]).toMatchObject({ entryPriceE6: "100000000", size: "1000000", exactAt: 60 });
  });
  it("the creation of the market is not recorded: no figure, and the list is not complete", async () => {
    const w = await bare({ open: 1 }); await w.fill("a", 5, "long", "1000000", 100); w.snap(50, SIDE.LONG, 1_000_000n); const r = at(w, ok); expect(r.p.positions[0]).toMatchObject({ entryPriceE6: null, size: null }); expect(r.f).toMatchObject({ complete: false }); expect(r.f.reason).toMatch(/creation/); expect(r.f.fills[0].realizedPnlAtoms).toBeNull();
  });
  it("the opening of the portfolio is not recorded, or came after the row: no entry, and the list is not complete; the size of the read stays", async () => {
    for (const open of [undefined, 9]) { const w = await bare({ market: true, open }); await w.fill("a", 5, "long", "1000000", 100); w.snap(50, SIDE.LONG, 1_000_000n); const r = at(w, ok); expect(r.p.positions[0]).toMatchObject({ entryPriceE6: null, size: "1000000" }); expect(r.f.complete).toBe(false); expect(r.f.reason).toMatch(/opening/); expect(r.f.fills[0].realizedPnlAtoms).toBeNull(); }
  });
  it("two liquidations in one slot: each may have cut the other's side, whichever was written first", async () => {
    for (const mineFirst of [true, false]) { const w = await World.make(); await w.fill("a", 5, "long", "1000000", 100); const other = () => w.event("o", 9, "liquidation", { actor: bob.b58, subject: P2.b58 }, { mode: "broke" }); if (!mineFirst) await other(); await w.close("l", 9, "broke", "long", "1000000"); expect(w.fills().l.size).toBe(mineFirst ? "1000000" : null); if (mineFirst) await other(); expect(w.fills().l.size).toBeNull(); }
  });
  it("a stored read from before a transaction that could not be read is not the position after it", async () => {
    const w = await World.make(); await w.fill("a", 1, "long", "1000000", 100); w.snap(5, SIDE.LONG, 1_000_000n); await w.event("u", 8, "unresolved_fill", {}, { op: "Trade", portfolios: [P.b58] }); expect(w.pos()[0]).toMatchObject({ entryPriceE6: null, size: null, source: null, readSlot: null });
  });
  it("a read that contradicts the fills: its own size at its own slot, no entry; neither list is complete, also when the read shows nothing", async () => {
    const w = await World.make(); await w.fill("a", 1, "long", "1000000", 100); w.snap(5, SIDE.LONG, 700_000n); let r = at(w, ok); expect(r.p.positions[0]).toMatchObject({ entryPriceE6: null, size: "700000", exactAt: 5 }); expect(r.f).toMatchObject({ complete: false }); expect(r.f.reason).toMatch(/do not add up/);
    w.snap(6, SIDE.LONG, 0n); r = at(w, ok); expect(r.p).toMatchObject({ positions: [], complete: false }); expect(r.p.reason).toMatch(/do not add up/);
  });
  it("a price that only the floating-point row has is not given where it cannot be exact", async () => {
    expect(exactPrice(row("a", 1, "long", "1", 100.000001))).toBe(100_000_001n); expect(exactPrice(row("a", 1, "long", "1", 2 ** 51 / 1e6))).toBeNull(); expect(exactPrice(row("a", 1, "long", "1", null, { priceE6: "9007199254740993" }))).toBe(9_007_199_254_740_993n);
  });
});

describe("routes", () => {
  it("market must be an address; the old Core has no such route; /lean/fills uses the chain read", async () => {
    const w = await World.make(); await w.fill("a", 1, "long", "1000000", 100); w.snap(5, SIDE.LONG, 5n);
    const indexer = { lastPass: Date.now(), lastSlot: 200, passes: 1, lastErr: "", behind: false, socket: null, complete: () => true, status: () => ({ slot: 200, complete: true }), staleMs: 300_000, requestsLastMinute: () => 0 };
    const ask = async (coreRules: string, path: string) => {
      const srv = http.createServer(createApi({ store: w.store, data: w.data, indexer, coreRules: coreRules as never, corsOrigins: ["*"] })); await new Promise<void>((r) => srv.listen(0, "127.0.0.1", () => r()));
      try { const r = await fetch(`http://127.0.0.1:${(srv.address() as { port: number }).port}${path}`); return { code: r.status, body: (await r.json()) as any }; } finally { srv.close(); }
    };
    expect((await ask("rewrite-v1", `/lean/fills?trader=${alice.b58}&market=x'--`)).code).toBe(400); expect((await ask("rewrite-v1", `/lean/fills?trader=${alice.b58}&market=`)).code).toBe(400);
    const r = await ask("rewrite-v1", `/lean/fills?trader=${alice.b58}&market=${M.b58}`); expect(r.code).toBe(200); expect(r.body.fills[0].realizedReason).toMatch(/do not add up/);
    expect((await ask("v2", `/lean/positions?trader=${alice.b58}`)).code).toBe(404);
  });
});
