/** rewrite-v1 market data on hand-made account bytes: the 24 h window, young markets, quiet markets, gaps, sources of the raw price. */
import { describe, expect, it } from "vitest";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData, sourcePrice } from "../../src/lean/marketData.js";

const H = 3_600_000, DAY = 24 * H, T0 = 1_800_000_000_000;
const M = "market1";

function setup() {
  const clock = { t: T0 };
  const store = new LocalLeanStore(":memory:");
  const data = new MarketData(store.db, {}, [{ market: M }], () => clock.t);
  let slot = 1000;
  const push = (price: number, o: { k?: [number, number]; oi?: number; status?: number; dSlots?: number } = {}) => {
    slot += o.dSlots ?? 10;
    const b = new Uint8Array(424), v = new DataView(b.buffer);
    b.set([..."MKTP"].map((x) => x.charCodeAt(0)));
    b[4] = o.status ?? 0;
    const word = (off: number, n: number) => v.setBigUint64(off, BigInt(n), true);
    word(280, price); word(288, slot);
    word(304, o.k?.[0] ?? 10_000_000_000_000); word(312, o.k?.[1] ?? 10_000_000_000_000);
    for (const off of [320, 328, 336, 344]) word(off, o.oi ?? 0);
    data.apply(M, { data: b, owner: "core" }, slot);
  };
  const born = (ms: number) => store.deps().insertLeanEvents([{ signature: "c", ix_index: 0, inner_index: 0, kind: "market_created", slab_address: M, actor: null, subject: null, amount: null, detail: {}, slot: 1, block_time: new Date(ms).toISOString() }]);
  const trade = (size: number, price: number, ms: number, sig: string) => store.deps().insertTradeRows([{ slab_address: M, trader: "t", side: "long", size: String(size), price, fee: 0, tx_signature: sig, asset_index: 0, leg_index: 0, is_liquidation: false, size_provenance: null, created_at: new Date(ms).toISOString() }]);
  const stat = (complete = true) => data.stats(complete).markets[M] as Record<string, unknown>;
  return { clock, data, store, push, born, trade, stat };
}

describe("market-stats", () => {
  it("a market never read is unknown everywhere, not zero", () => {
    const { stat } = setup();
    expect(stat()).toMatchObject({ markE6: null, indexE6: null, high24hE6: null, open24hE6: null, since: null, oiLongE6: null, funding8hE6: null, fundingPaidLast8hE6: null, createdAt: null, status: "setup" });
  });

  it("older than 24 h: samples and trades outside the window are left out; open is the first of the window", async () => {
    const x = setup();
    await x.born(T0 - 3 * DAY);
    x.clock.t = T0 - 30 * H; x.push(500_000_000);
    await x.trade(1_000_000, 500, x.clock.t, "old");
    x.clock.t = T0 - 23 * H; x.push(100_000_000);
    x.clock.t = T0 - 10 * H; x.push(130_000_000);
    x.clock.t = T0 - 1 * H; x.push(90_000_000);
    await x.trade(2_000_000, 90, x.clock.t, "new");
    x.clock.t = T0;
    expect(x.stat()).toMatchObject({ markE6: "90000000", high24hE6: "130000000", low24hE6: "90000000", open24hE6: "100000000", since: T0 - 23 * H, volume24hE6: "180000000", trades24h: 1 });
    expect(x.stat(false)).toMatchObject({ volume24hE6: null, trades24h: null });
  });

  it("younger than 24 h: since creation", async () => {
    const x = setup();
    await x.born(T0);
    x.push(100_000_000);
    x.clock.t = T0 + 2 * H; x.push(110_000_000);
    expect(x.stat()).toMatchObject({ open24hE6: "100000000", high24hE6: "110000000", since: T0, createdAt: T0 });
  });

  it("without trades: volume 0 is known, not null", () => {
    const x = setup();
    x.push(100_000_000);
    expect(x.stat()).toMatchObject({ volume24hE6: "0", trades24h: 0, oiLongE6: "0" });
  });

  it("an unread fill makes volume unknown while it is inside the window", async () => {
    const x = setup();
    x.push(100_000_000);
    await x.store.deps().insertLeanEvents([{ signature: "u", ix_index: 0, inner_index: 0, kind: "unresolved_fill", slab_address: M, actor: null, subject: null, amount: null, detail: {}, slot: 2, block_time: new Date(T0).toISOString() }]);
    expect(x.stat().volume24hE6).toBeNull();
    x.clock.t = T0 + DAY + 1000;
    expect(x.stat().volume24hE6).toBe("0");
  });

  it("funding charged is exact across a gap (the accumulators add up), and unknown when the gap straddles the 8 h edge", async () => {
    const x = setup();
    const K = 10_000_000_000_000;
    await x.born(T0);
    x.push(100_000_000, { oi: 5 });
    // longs paid 2,000,000 index units per unit with the price unchanged: 2 bp = 200 millionths
    x.clock.t = T0 + 2 * H;
    x.push(100_000_000, { oi: 5, k: [K - 200_000_000, K + 200_000_000], dSlots: 18_000 });
    expect(x.stat()).toMatchObject({ fundingPaidLast8hE6: "200" });
    // the price rose one dollar and longs paid 50 units of it: kLong moves by 1_000_000 * 10_000 - 100_000_000
    x.clock.t = T0 + 3 * H;
    x.push(101_000_000, { oi: 5, k: [K - 200_000_000 + 9_900_000_000, K + 200_000_000 - 9_900_000_000], dSlots: 9000 });
    expect(x.stat().fundingPaidLast8hE6).toBe("299");
    x.clock.t = T0 + 20 * H;
    x.push(101_000_000, { oi: 5, k: [K + 9_700_000_000, K - 9_700_000_000], dSlots: 100 });
    expect(x.stat().fundingPaidLast8hE6).toBeNull();
  });

  it("shorts pay: negative", async () => {
    const x = setup();
    const K = 10_000_000_000_000;
    await x.born(T0);
    x.push(100_000_000, { oi: 5 });
    x.clock.t = T0 + 60_000;
    x.push(100_000_000, { oi: 5, k: [K + 100_000_000, K - 100_000_000], dSlots: 150 });
    expect(x.stat()).toMatchObject({ fundingPaidLast8hE6: "-100", funding8hE6: "-48000" });
  });

  it("status follows the market account; a closed account is ended", () => {
    const x = setup();
    x.push(100_000_000, { status: 1 });
    expect(x.stat().status).toBe("closing");
    x.data.apply(M, null, 99_999);
    expect(x.data.wanted()).toContain(M); // one empty answer (a node that lost the account) closes nothing
    x.data.apply(M, null, 100_000);
    expect(x.stat().status).toBe("ended");
    expect(x.data.wanted()).toEqual([]);
  });

  it("candles group the minute rows; no history is made up", () => {
    const x = setup();
    x.push(100);
    x.clock.t = T0 + 60_000; x.push(120);
    x.clock.t = T0 + 10 * 60_000; x.push(80);
    const five = x.data.candles(M, 300, undefined, true);
    expect(five.map((k) => [k.o, k.h, k.l, k.c, k.v])).toEqual([["100", "120", "100", "120", "0"], ["80", "80", "80", "80", "0"]]);
    expect(five[1].t - five[0].t).toBe(600_000);
  });
});

describe("raw price sources", () => {
  it("a verified Pyth update is scaled to E6; a partly verified one is not used", () => {
    const b = new Uint8Array(134), v = new DataView(b.buffer);
    v.setBigUint64(0, 0xcdf47e9d6323f122n, true);
    b[40] = 1;
    v.setBigInt64(73, 6_543_210_000n, true);
    v.setInt32(89, -8, true);
    expect(sourcePrice(b)).toBe(65_432_100n);
    b[40] = 0;
    expect(sourcePrice(b)).toBeNull();
  });
});
