/** data-path-1224 / sta54118: entry price per position and realised profit, fee, funding per fill: proven or null with a reason. */
import http from "node:http";
import { afterEach, describe, expect, it } from "vitest";
import { createApi } from "../../src/lean/api.js";
import { foldFills, positionsOf, fillsOf, FUNDING_REASON, type FoldRow } from "../../src/lean/positions.js";
import { begun } from "./begun.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { MAGIC, RW_MARKET_SIZE, RW_PORTFOLIO_SIZE, RwLegOff, RwMktOff, RwPflOff, SIDE } from "../../src/lean/layout.js";
import { encodeBase58 } from "../../src/lib/base58.js";

const key = (n: number) => { const b = new Uint8Array(32); b[0] = n; b[31] = n; return { bytes: b, b58: encodeBase58(b) }; };
const alice = key(1), pflA = key(2), M = key(3), N = key(4);
/** an RW market account with this status byte (0 active, 1 winding down, 2 resolved); no mark, so no price sample */
const market = (status = 0) => { const b = new Uint8Array(RW_MARKET_SIZE); new DataView(b.buffer).setUint32(0, MAGIC.MARKET, true); b[RwMktOff.status] = status; return { data: b, owner: "core" }; };
const LATER = 1_000_000_000; // the slot of the market read: after everything in the test
let n = 0;
const row = (side: "long" | "short", size: number, price: number, o: Partial<FoldRow> = {}): FoldRow => ({ market: M.b58, side, size: String(size), price, liquidation: false, kind: "trade", sig: `s${++n}`, ordinal: 0, slot: 100 + n, at: new Date(1_700_000_000_000 + n * 60_000).toISOString(), ...o });
const reset = () => { n = 0; };

describe("ordering doubt is not forgotten when the position goes flat", () => {
  it("same-slot opposite fills of two transactions, then a close: no realised figure is proven", async () => {
    reset();
    const store = new LocalLeanStore(":memory:"), deps = store.deps(); await begun(store, [M.b58], [pflA.b58], alice.b58);
    await deps.insertTradeRows([trade("a", 0, "long", 1_000_000, 100), trade("b", 1, "short", 1_000_000, 120)]);
    store.markSeen("a", 500); store.markSeen("b", 500);
    await deps.insertLeanEvents([fillEvent("a", 0, 500, null), fillEvent("b", 0, 500, null)]); // the decoder writes the event with every row
    const f = fillsOf(store, alice.b58, undefined, 10, { slot: 999, complete: true }).fills;
    expect(f.every((x) => x.realizedPnlAtoms === null && /order is not known/.test(x.realizedReason ?? ""))).toBe(true);
  });
  it("a fill with no known slot is not ordered silently", async () => {
    const store = new LocalLeanStore(":memory:"), deps = store.deps(); await begun(store, [M.b58], [pflA.b58], alice.b58);
    await deps.insertTradeRows([trade("a", 0, "long", 1_000_000, 100), trade("b", 1, "short", 1_000_000, 120)]);
    store.markSeen("b", 0); // no slot (a given-up transaction)
    await deps.insertLeanEvents([fillEvent("a", 0, 100, null), fillEvent("b", 0, 101, null)]);
    const f = fillsOf(store, alice.b58, undefined, 10, { slot: 999, complete: true }).fills;
    expect(f.every((x) => x.realizedPnlAtoms === null)).toBe(true);
  });
  it("a flat fold with a chain leg that no fill explains lists the chain size, without an entry", async () => {
    const { store, data } = await world({ slot: 150, side: SIDE.SHORT, raw: 700_000n });
    await store.deps().insertTradeRows([trade("d", 3, "short", 1_500_000, 130)]); store.markSeen("d", 120); await store.deps().insertLeanEvents([fillEvent("d", 0, 120, null)]);
    const p = positionsOf(store, data, alice.b58, { slot: 200, complete: true }).positions[0];
    expect(p.entryPriceE6).toBeNull(); expect(p.size).toBe("700000");
  });
});

describe("fold", () => {
  it("opens, adds, reduces, turns round: average entry and realised profit follow the rules", () => {
    reset();
    const a = row("long", 1_000_000, 100), b = row("long", 1_000_000, 110), c = row("short", 500_000, 120), d = row("short", 2_000_000, 90);
    const f = foldFills([a, b, c, d]).get(M.b58)!;
    // after a, b: 2.0 units at avg 105. c closes 0.5 at 120: +7.5. d closes the remaining 1.5 at 90: -22.5, opens 0.5 short at 90.
    expect(f.realized.get(a)).toBe(0n); expect(f.realized.get(c)).toBe(7_500_000n); expect(f.realized.get(d)).toBe(-22_500_000n);
    expect(f.pos).toBe(-500_000n); expect(f.cost / 500_000n).toBe(90_000_000n);
    expect(f.broken).toBeNull(); expect(f.unsure).toBeNull();
  });
  it("a short that is bought back at a lower price is a profit", () => {
    reset();
    const a = row("short", 1_000_000, 100), b = row("long", 1_000_000, 80);
    const f = foldFills([a, b]).get(M.b58)!;
    expect(f.realized.get(b)).toBe(20_000_000n); expect(f.pos).toBe(0n);
  });
  it("a liquidation that the fills do not explain breaks the fold; one that they do keeps the average and has no realised figure", () => {
    reset();
    const open = row("long", 2_000_000, 100), liq = row("long", 1_000_000, 90, { liquidation: true, ordinal: 1000 }); // the decoder writes the VICTIM's side
    const ok = foldFills([open, liq]).get(M.b58)!;
    expect(ok.broken).toBeNull(); expect(ok.pos).toBe(1_000_000n); expect(ok.cost / 1_000_000n).toBe(100_000_000n); expect(ok.realized.get(liq)).toBeNull();
    reset();
    const lone = foldFills([row("short", 1_000_000, 90, { liquidation: true })]).get(M.b58)!;
    expect(lone.broken).toMatch(/not explain/);
  });
  it("opposite fills of different transactions in one slot cannot be ordered", () => {
    reset();
    const a = row("long", 1_000_000, 100, { slot: 500 }), b = row("short", 1_000_000, 101, { slot: 500 });
    expect(foldFills([a, b]).get(M.b58)!.everUnsure).toMatch(/order is not known/);
  });
  it("two fills of ONE transaction on the same side are fine", () => {
    reset();
    const a = row("long", 1_000_000, 100, { slot: 500, sig: "x", ordinal: 0 }), b = row("long", 1_000_000, 102, { slot: 500, sig: "x", ordinal: 1 });
    const f = foldFills([a, b]).get(M.b58)!; expect(f.unsure).toBeNull(); expect(f.cost / 2_000_000n).toBe(101_000_000n);
  });
  it("markets are folded apart", () => {
    reset();
    const m = foldFills([row("long", 1_000_000, 100), row("short", 1_000_000, 50, { market: N.b58 })]);
    expect(m.get(M.b58)!.pos).toBe(1_000_000n); expect(m.get(N.b58)!.pos).toBe(-1_000_000n);
  });
});

function pfl(side: number, raw: bigint, owner = alice.bytes) {
  const b = new Uint8Array(RW_PORTFOLIO_SIZE), v = new DataView(b.buffer);
  v.setUint32(0, MAGIC.PORTFOLIO, true); b.set(owner, RwPflOff.owner);
  const base = RwPflOff.headerSize; b[base + RwLegOff.active] = 1; b[base + RwLegOff.side] = side; v.setBigUint64(base + RwLegOff.marketId, 7n, true); b.set(M.bytes, base + RwLegOff.market); v.setBigUint64(base + RwLegOff.rawBasis, raw, true);
  return b;
}
const trade = (sig: string, ord: number, side: string, size: number, price: number) => ({ tx_signature: sig, leg_index: 0, slab_address: M.b58, trader: alice.b58, side, size: String(size), price, fee: 0, is_liquidation: false, created_at: new Date(1_700_000_000_000 + ord * 1000).toISOString() }) as never;
const fillEvent = (sig: string, ord: number, slot: number, fee: string | null, mark?: string) => ({ signature: sig, ix_index: 0, inner_index: 1_000_000 + ord, kind: "fill", slab_address: M.b58, actor: alice.b58, subject: pflA.b58, amount: "1", slot, block_time: null, detail: { fill_ordinal: ord, fee_atoms: fee, ...(mark ? { mark_price_e6: mark } : {}) } }) as never;

async function world(snapshot?: { slot: number; side: number; raw: bigint }) {
  const store = new LocalLeanStore(":memory:"), deps = store.deps(), data = new MarketData(store.db, {}, [], () => 1_700_000_000_000); await begun(store, [M.b58], [pflA.b58], alice.b58);
  await deps.insertMarketRow({ slab_address: M.b58, status: "active", trading_fee_bps: 10 } as never);
  await deps.insertTradeRows([trade("a", 0, "long", 1_000_000, 100), trade("b", 1, "long", 1_000_000, 110), trade("c", 2, "short", 500_000, 120)]);
  [["a", 100], ["b", 101], ["c", 102]].forEach(([s, sl]) => store.markSeen(s as string, sl as number));
  await deps.insertLeanEvents([fillEvent("a", 0, 100, "100000"), fillEvent("b", 0, 101, null), fillEvent("c", 0, 102, "0")] as never);
  data.apply(M.b58, market(), LATER);
  if (snapshot) data.saveSnapshot(pflA.b58, snapshot.slot, pfl(snapshot.side, snapshot.raw));
  return { store, data };
}

describe("positions", () => {
  it("fold-only without a chain read: the entry is given, the proof says it was not checked", async () => {
    const { store, data } = await world();
    const p = positionsOf(store, data, alice.b58, { slot: 200, complete: true }).positions;
    expect(p).toHaveLength(1);
    expect(p[0]).toMatchObject({ market: M.b58, side: "long", size: "1500000", entryPriceE6: "105000000", proof: "fold-only", source: "fills", readSlot: null, readAgeMs: null });
  });
  it("a read taken after the last fill that agrees is named as what it is: a stored read, its slot and its age", async () => {
    const { store, data } = await world({ slot: 150, side: SIDE.LONG, raw: 1_500_000n });
    const p = positionsOf(store, data, alice.b58, { slot: 200, complete: true }).positions[0];
    expect(p).toMatchObject({ proof: "fold-only", size: "1500000", entryPriceE6: "105000000", source: "stored-read", readSlot: 150, readAgeMs: 0, reason: null });
  });
  it("no entry price when the chain holds another size (a takeover, an ADL, a missed fill)", async () => {
    const { store, data } = await world({ slot: 150, side: SIDE.LONG, raw: 900_000n });
    const p = positionsOf(store, data, alice.b58, { slot: 200, complete: true }).positions[0];
    expect(p.entryPriceE6).toBeNull(); expect(p.proof).toBe("unknown"); expect(p.reason).toMatch(/do not add up/);
  });
  it("a chain read older than the last fill proves nothing and contradicts nothing", async () => {
    const { store, data } = await world({ slot: 90, side: SIDE.LONG, raw: 1_000_000n });
    expect(positionsOf(store, data, alice.b58, { slot: 200, complete: true }).positions[0]).toMatchObject({ proof: "fold-only", source: "fills", readSlot: null });
  });
  it("while the indexer is catching up there is no entry price", async () => {
    const { store, data } = await world();
    const p = positionsOf(store, data, alice.b58, { slot: 200, complete: false }).positions[0];
    expect(p.entryPriceE6).toBeNull(); expect(p.reason).toMatch(/catching up/);
  });
  it("a position that was closed is not listed", async () => {
    const { store, data } = await world();
    await store.deps().insertTradeRows([trade("d", 3, "short", 1_500_000, 130)]); store.markSeen("d", 103); await store.deps().insertLeanEvents([fillEvent("d", 0, 103, null)]);
    expect(positionsOf(store, data, alice.b58, { slot: 200, complete: true }).positions).toEqual([]);
  });
});

describe("fills", () => {
  it("realised profit, measured fee and the taker's share, funding null with its reason", async () => {
    const { store } = await world();
    const f = fillsOf(store, alice.b58, undefined, 10, { slot: 999, complete: true }).fills;
    expect(f.map((x) => x.sig)).toEqual(["c", "b", "a"]);
    const [c, b, a] = f;
    expect(c.realizedPnlAtoms).toBe("7500000"); expect(c.feeAtoms).toBe("0"); expect(c.feeTakerAtoms).toBe("0");
    expect(b.realizedPnlAtoms).toBe("0"); expect(b.feeAtoms).toBeNull(); expect(b.feeTakerAtoms).toBeNull(); expect(b.feeReason).toMatch(/attributed/);
    expect(a.feeAtoms).toBe("100000"); expect(a.feeTakerAtoms).toBeNull(); expect(a.feeReason).toMatch(/not provable/); // 100000 is one fee of 10 bps on 100 quote, not two
    for (const x of f) { expect(x.fundingAtoms).toBeNull(); expect(x.fundingReason).toBe(FUNDING_REASON); }
  });
  it("both sides charged: exactly two fees, the taker's is half", async () => {
    const store = new LocalLeanStore(":memory:"), deps = store.deps(); await begun(store, [M.b58], [pflA.b58], alice.b58);
    await deps.insertMarketRow({ slab_address: M.b58, status: "active", trading_fee_bps: 10 } as never);
    await deps.insertTradeRows([trade("a", 0, "long", 1_000_000, 100)]); store.markSeen("a", 100);
    await deps.insertLeanEvents([fillEvent("a", 0, 100, "200000", "100000000")]);
    const f = fillsOf(store, alice.b58, undefined, 10, { slot: 999, complete: true }).fills[0];
    expect(f.feeAtoms).toBe("200000"); expect(f.feeTakerAtoms).toBe("100000");
  });
  it("no realised figure while the history is not whole", async () => {
    const { store } = await world();
    const f = fillsOf(store, alice.b58, undefined, 10, { slot: 999, complete: false }).fills;
    expect(f.every((x) => x.realizedPnlAtoms === null && /catching up/.test(x.realizedReason ?? ""))).toBe(true);
  });
});

const servers: http.Server[] = [];
afterEach(() => { for (const s of servers.splice(0)) s.close(); });
describe("routes", () => {
  it("GET /lean/positions and /lean/fills; a bad trader is a 400", async () => {
    const { store, data } = await world();
    const indexer = { lastPass: Date.now(), lastSlot: 200, passes: 1, lastErr: "", behind: false, socket: null, complete: () => true, status: () => ({ slot: 200, complete: true }), staleMs: 300_000, requestsLastMinute: () => 0 };
    const srv = http.createServer(createApi({ store, data, indexer, coreRules: "rewrite-v1", corsOrigins: ["*"] })); servers.push(srv);
    await new Promise<void>((r) => srv.listen(0, "127.0.0.1", () => r()));
    const port = (srv.address() as { port: number }).port;
    const get = (path: string) => new Promise<{ code: number; body: any }>((resolve) => http.get({ port, host: "127.0.0.1", path }, (res) => { let s = ""; res.on("data", (c) => (s += c)); res.on("end", () => resolve({ code: res.statusCode!, body: JSON.parse(s) })); }));
    const p = await get(`/lean/positions?trader=${alice.b58}`);
    expect(p.code).toBe(200); expect(p.body.positions[0].entryPriceE6).toBe("105000000"); expect(p.body.funding.known).toBe(false); expect(p.body.throughSlot).toBe(200);
    const f = await get(`/lean/fills?trader=${alice.b58}&limit=2`);
    expect(f.body.fills.map((x: any) => x.sig)).toEqual(["c", "b"]);
    expect((await get("/lean/positions")).code).toBe(400);
    expect((await get("/lean/fills?trader=x%27--")).code).toBe(400);
  });
});
