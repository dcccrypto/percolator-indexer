import { describe, expect, it } from "vitest";
import { IndexLag, createChainSlotCache } from "../src/lib/indexLag.js";

describe("IndexLag", () => {
  it("starts empty: nulls, not zeros", () => {
    const lag = new IndexLag(() => 1_000_000);
    const s = lag.snapshot(500);
    expect(s.lastIndexedSlot).toBeNull();
    expect(s.lastIndexedAgeMs).toBeNull();
    expect(s.slotsBehind).toBeNull();
    expect(s.ingestDelay).toEqual({ n: 0, p50Ms: null, p95Ms: null, maxMs: null });
    expect(s.chainSlot).toBe(500);
  });

  it("tracks the highest slot (out-of-order deliveries do not move it back), the age, and slots behind", () => {
    let t = 10_000_000;
    const lag = new IndexLag(() => t);
    lag.record({ source: "webhook", slot: 100, blockTimeSec: null });
    lag.record({ source: "poll", slot: 90, blockTimeSec: null });
    t += 2_500;
    const s = lag.snapshot(130);
    expect(s.lastIndexedSlot).toBe(100);
    expect(s.slotsBehind).toBe(30);
    expect(s.lastIndexedAgeMs).toBe(2_500);
    expect(s.bySource.webhook.lastIndexedAgeMs).toBe(2_500);
    expect(lag.snapshot(50).slotsBehind).toBe(0); // chain slot read older than the indexed slot: floored, never negative
  });

  it("ingest delay = indexed-at minus block time, per source and combined, with percentiles", () => {
    const t = 1_000_000_000;
    const lag = new IndexLag(() => t);
    for (let i = 1; i <= 100; i++) lag.record({ source: "stream", slot: i, blockTimeSec: t / 1000 - i / 10 }); // delays 100..10000 ms
    lag.record({ source: "webhook", slot: 200, blockTimeSec: t / 1000 - 1 });
    const s = lag.snapshot(null);
    expect(s.bySource.stream.n).toBe(100);
    expect(s.bySource.stream.p50Ms).toBe(5_100);
    expect(s.bySource.stream.p95Ms).toBe(9_600);
    expect(s.bySource.stream.maxMs).toBe(10_000);
    expect(s.bySource.webhook).toMatchObject({ n: 1, p50Ms: 1_000, maxMs: 1_000 });
    expect(s.bySource.poll.n).toBe(0);
    expect(s.ingestDelay.n).toBe(101);
    expect(s.slotsBehind).toBeNull(); // no chain slot
  });

  it("clamps a block time in the future to 0, ignores junk, and bounds the ring", () => {
    const t = 5_000_000;
    const lag = new IndexLag(() => t);
    lag.record({ source: "poll", slot: Number.NaN, blockTimeSec: t / 1000 + 60 });
    lag.record({ source: "poll", slot: -5, blockTimeSec: Number.NaN });
    lag.record({ source: "poll", slot: null, blockTimeSec: 0 });
    let s = lag.snapshot(1);
    expect(s.bySource.poll.n).toBe(1);
    expect(s.bySource.poll.maxMs).toBe(0);
    expect(s.lastIndexedSlot).toBeNull();
    for (let i = 0; i < 500; i++) lag.record({ source: "poll", slot: i, blockTimeSec: t / 1000 - 1 });
    s = lag.snapshot(1);
    expect(s.bySource.poll.n).toBe(200);
    expect(s.lastIndexedSlot).toBe(499);
  });
});

describe("createChainSlotCache", () => {
  it("collapses concurrent callers into one probe and serves the cache inside the TTL", async () => {
    let calls = 0;
    let t = 0;
    const get = createChainSlotCache({ getSlot: async () => (calls++, 777), ttlMs: 5_000, now: () => t });
    const [a, b, c] = await Promise.all([get(), get(), get()]);
    expect([a, b, c]).toEqual([777, 777, 777]);
    expect(calls).toBe(1);
    t = 4_999;
    await get();
    expect(calls).toBe(1);
    t = 5_000;
    await get();
    expect(calls).toBe(2);
  });

  it("a failed probe yields null, is cached for the window (no retry storm) and recovers after it", async () => {
    let calls = 0;
    let fail = true;
    let t = 0;
    const get = createChainSlotCache({
      getSlot: async () => {
        calls++;
        if (fail) throw new Error("rpc down");
        return 42;
      },
      ttlMs: 1_000,
      now: () => t,
    });
    expect(await get()).toBeNull();
    expect(await get()).toBeNull();
    expect(calls).toBe(1);
    fail = false;
    t = 1_000;
    expect(await get()).toBe(42);
  });
});
