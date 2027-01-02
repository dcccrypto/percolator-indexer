/**
 * A slot is not 0.4 s everywhere (devnet about 0.24 s, mainnet about 0.216 s): every figure the indexer turns from slots into time has to use the chain's own slot time.
 * Rows at 216, 239 and 400 ms, through the service's loop (the chain answers getRecentPerformanceSamples).
 */
import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";

process.env.NETWORK ??= "devnet";
const W = JSON.parse(readFileSync(new URL("./fixtures/rewrite-world.json", import.meta.url), "utf8"));
process.env.PROGRAM_ID ??= W.programs.core;
const programs = programsFromJson({ core: W.programs.core, propAmm: W.programs.propAmm, insurance: W.programs.insurance, dex: W.dex, coreRules: "rewrite-v1" });

const T0 = 1_800_000_000_000, M = "market_slot_time", SPEEDS = [216, 239, 400];

/** one market whose mark was last updated `lag` slots before the read; the chain's clock is `clock.t`, its slot time `clock.slotMs` */
function world(slotMs: number, store = new LocalLeanStore(":memory:")) {
  const clock = { t: T0, slot: 1_000_000, slotMs, lag: 0, kLong: 10_000_000_000_000_000n, samples: "ok" as "ok" | "fail" | "empty" | "hang", asked: 0 };
  const account = () => {
    const b = new Uint8Array(424), v = new DataView(b.buffer);
    b.set([..."MKTP"].map((x) => x.charCodeAt(0)));
    v.setBigUint64(280, 100_000_000n, true);
    v.setBigUint64(288, BigInt(clock.slot - clock.lag), true);
    v.setBigUint64(304, clock.kLong, true);
    v.setBigUint64(312, 20_000_000_000_000_000n - clock.kLong, true); // NewPrice.lean: kLong + kShort is invariant on uncut sides
    for (const off of [320, 328, 336, 344]) v.setBigUint64(off, 1_000_000n, true);
    return { data: [Buffer.from(b).toString("base64"), "base64"], owner: "core" };
  };
  const rpc: RpcCall = async (method, params) => {
    if (method === "getSignaturesForAddress") return [];
    if (method === "getRecentPerformanceSamples") {
      clock.asked++;
      if (clock.samples === "fail") throw new Error("429");
      if (clock.samples === "hang") return new Promise(() => {});
      if (clock.samples === "empty") return [];
      return Array.from({ length: 5 }, () => ({ numSlots: 1000, samplePeriodSecs: clock.slotMs }));
    }
    if (method === "getMultipleAccounts") return { context: { slot: clock.slot }, value: (params[0] as string[]).map(account) };
    throw new Error(`unexpected ${method}`);
  };
  const data = new MarketData(store.db, {}, [{ market: M }], () => clock.t);
  const indexer = new Indexer({ store, rpc, programs, sources: [W.dex], pollMs: 30_000, market: { data, dex: W.dex }, now: () => clock.t });
  /** `ms` of chain time pass, then one turn of the loop */
  const after = async (ms: number) => { clock.t += ms; clock.slot += Math.round(ms / clock.slotMs); await indexer.tick(); };
  const stat = () => data.stats(true).markets[M] as Record<string, any>;
  return { clock, store, data, indexer, after, stat };
}

describe.each(SPEEDS)("at %i ms a slot", (slotMs) => {
  it("funding8hE6 is what 8 h of clock time cost, and agrees with the paid figure", async () => {
    const x = world(slotMs);
    await x.store.deps().insertLeanEvents([{ signature: "c", ix_index: 0, inner_index: 0, kind: "market_created", slab_address: M, actor: null, subject: null, amount: null, detail: {}, slot: 1, block_time: new Date(T0).toISOString() }]);
    await x.after(0);
    for (let min = 1; min <= 480; min++) {
      const before = x.clock.slot;
      x.clock.kLong -= 1_000_000n * BigInt(Math.round(60_000 / slotMs)); // the same funding every slot
      await x.after(60_000);
      expect(x.clock.slot - before).toBe(Math.round(60_000 / slotMs));
    }
    const { funding8hE6, fundingPaidLast8hE6 } = x.stat();
    expect(Number(fundingPaidLast8hE6)).toBeGreaterThan(470 * Math.round(60_000 / slotMs)); // one per slot: 72,000 only at 400 ms
    expect(Math.abs(Number(funding8hE6) / Number(fundingPaidLast8hE6) - 1)).toBeLessThan(0.01);
  });

  it("the age of the price and its candle are those of the clock", async () => {
    const x = world(slotMs);
    x.clock.t = T0 + 60_000 + 25_000; // 25 s into a minute, the mark is 20 s old: same minute
    x.clock.lag = Math.round(20_000 / slotMs);
    await x.after(0);
    expect(Math.abs(x.stat().markAgeMs - 20_000)).toBeLessThan(slotMs);
    expect(Number.isInteger(x.stat().markAgeMs)).toBe(true);
    expect(Number.isInteger(x.stat().since)).toBe(true);
    expect(x.data.candles(M, 60, undefined, true).map((c) => c.t)).toEqual([T0 + 60_000]);
  });
});

describe("the slot time is measured, kept fresh and survives a failing read", () => {
  /** the age reported for a mark that is 100 s of slots old at `slotMs` */
  const ageOf100s = async (x: ReturnType<typeof world>, slotMs: number) => {
    x.clock.lag = 100_000 / slotMs; // whole for 200 and 250
    x.clock.slot += 10 * x.clock.lag; // so the oracle slot moves forward and a new sample is taken
    await x.after(10_000);
    return x.stat().markAgeMs as number;
  };

  it("a change of the chain's speed is taken up within a minute or so", async () => {
    const x = world(400);
    await x.after(0);
    x.clock.slotMs = 200;
    for (let i = 0; i < 8; i++) await x.after(10_000);
    expect(await ageOf100s(x, 200)).toBe(100_000);
  });

  it("a failed or empty answer keeps the last measured value", async () => {
    for (const how of ["fail", "empty"] as const) {
      const x = world(200);
      await x.after(0);
      x.clock.samples = how;
      for (let i = 0; i < 60; i++) await x.after(10_000);
      expect(x.clock.asked).toBeGreaterThan(5);
      expect(await ageOf100s(x, 200)).toBe(100_000);
    }
  });

  it("a read that failed is tried again within a minute, not after half an hour", async () => {
    const x = world(200);
    x.clock.samples = "fail";
    await x.after(0);
    x.clock.samples = "ok";
    for (let i = 0; i < 7; i++) await x.after(10_000);
    expect(await ageOf100s(x, 200)).toBe(100_000);
  });

  it("a restart while the chain does not answer starts from what was measured before", async () => {
    const first = world(200);
    await first.after(0);
    const second = world(200, first.store);
    second.clock.samples = "fail";
    second.clock.slot = first.clock.slot; second.clock.t = first.clock.t;
    expect(await ageOf100s(second, 200)).toBe(100_000);
  });

  it("a read that never answers does not stop the loop", { timeout: 15_000 }, async () => {
    const x = world(400);
    x.clock.samples = "hang";
    await x.after(0);
    await x.after(70_000);
    expect(x.stat().markE6).toBe("100000000");
    expect(x.clock.asked).toBe(2); // one a minute: a read that hangs does not keep the next one from being asked
  });
});
