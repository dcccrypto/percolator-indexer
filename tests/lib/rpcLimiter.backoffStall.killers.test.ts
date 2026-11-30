// Backoff / stall pins for RpcLimiter on its *default* clock and sleep (Date.now + setTimeout) under vitest fake
// timers. The other limiter specs inject now/sleep, so the production path was never driven with a wall-clock step.
// Each block names the mutants (J-20261124 report ids) it kills. No real sleeps: every wait is a fake-timer advance.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { RpcLimiter, paceConnection } from "../../src/lib/rpcLimiter.js";

const T0 = 1_700_000_000_000;
const rateLimited = () => new Error("429 Too Many Requests: {\"jsonrpc\":\"2.0\"}");

beforeEach(() => {
  vi.useFakeTimers({ now: T0 });
});
afterEach(() => {
  vi.useRealTimers();
});

/** Step the wall clock (Date.now) without firing or shifting timers, like an NTP correction. */
function stepClock(deltaMs: number) {
  vi.setSystemTime(Date.now() + deltaMs);
}

/** Advance fake time ms at a time until `done()` or `limitMs` passes; returns the ms advanced. */
async function advanceUntil(done: () => boolean, limitMs: number): Promise<number> {
  let spent = 0;
  await vi.advanceTimersByTimeAsync(0);
  while (!done() && spent < limitMs) {
    await vi.advanceTimersByTimeAsync(1);
    spent++;
  }
  return spent;
}

describe("a 429's backoff never pulls the shared slot earlier than slots already reserved (N01)", () => {
  it("queued callers and a caller that arrives after the 429 keep minIntervalMs spacing", async () => {
    const l = new RpcLimiter({ minIntervalMs: 100, baseBackoffMs: 50 });
    const starts: number[] = [];
    const a = l.run(async () => { starts.push(Date.now() - T0); throw rateLimited(); }, 0).catch(() => {});
    const queued = [1, 2, 3].map(() => l.run(async () => { starts.push(Date.now() - T0); })); // slots 100, 200, 300
    const late = a.then(() => l.run(async () => { starts.push(Date.now() - T0); }));
    await vi.advanceTimersByTimeAsync(1_000);
    await Promise.all([...queued, late]);
    // Plain assignment would put `late` at 50 ms, between two callers that already hold slots.
    expect(starts.slice().sort((x, y) => x - y)).toEqual([0, 100, 200, 300, 400]);
  });
});

describe("a backwards wall-clock step keeps waits relative (R01, R03)", () => {
  it("a step back while idle does not add the step to the next caller's wait", async () => {
    const l = new RpcLimiter({ minIntervalMs: 100 });
    await l.run(async () => {}); // reserves T0 + 100
    stepClock(-10_000);
    let started = false;
    const p = l.run(async () => { started = true; });
    await vi.advanceTimersByTimeAsync(99);
    expect(started).toBe(false); // still waits the remaining interval
    await vi.advanceTimersByTimeAsync(1);
    expect(started).toBe(true); // without the shift: 10 100 ms; with the sign flipped: 20 100 ms
    await p;
  });

  it("a step back after a queued sleep is measured from the post-sleep clock (A06)", async () => {
    const l = new RpcLimiter({ minIntervalMs: 100 });
    await l.run(async () => {}); // slot T0, reserves T0 + 100
    // Second caller sleeps 100 ms for its slot, then the clock steps back 60 ms while it runs.
    await Promise.all([l.run(async () => { stepClock(-60); }), vi.advanceTimersByTimeAsync(100)]);
    let started = false;
    const p = l.run(async () => { started = true; });
    // The remaining interval is 100 ms. A stale pre-sleep lastNow misses 40 ms of the step and waits 160 ms.
    expect(await advanceUntil(() => started, 1_000)).toBe(100);
    await p;
  });
});

describe("a backwards step while a call is in flight and then 429s does not stall (BUG-1, N07)", () => {
  it("the next caller waits one backoff, not the 10-minute step", async () => {
    const l = new RpcLimiter({ minIntervalMs: 125 }); // TradeIndexer's options: production backoff defaults
    await l.run(async () => {});
    let started = false;
    const p = l
      .run(async () => { stepClock(-600_000); throw rateLimited(); }, 0)
      .catch(() => {})
      .then(() => l.run(async () => { started = true; }));
    // 125 ms to the in-flight call's slot, then the 500 ms default backoff. The pre-#456 code waited 600 250 ms.
    expect(await advanceUntil(() => started, 2_000)).toBe(625);
    await p;
  });

  it("the call's own retry also waits one backoff", async () => {
    const l = new RpcLimiter({ minIntervalMs: 125 });
    await l.run(async () => {});
    let calls = 0;
    const p = l.run(async () => {
      calls++;
      if (calls === 1) { stepClock(-600_000); throw rateLimited(); }
      return "ok";
    });
    expect(await advanceUntil(() => calls === 2, 2_000)).toBe(625);
    await expect(p).resolves.toBe("ok");
  });
});

describe("paceConnection paces every history read and forwards maxRetries (P01-P04)", () => {
  for (const name of ["getSignaturesForAddress", "getParsedTransactions", "getParsedTransaction"] as const) {
    it(`${name} waits for the shared slot`, async () => {
      const l = new RpcLimiter({ minIntervalMs: 100 });
      const starts: number[] = [];
      const conn = paceConnection({ async [name]() { starts.push(Date.now() - T0); return 1; } } as Record<string, () => Promise<number>>, l);
      const both = Promise.all([conn[name](), conn[name]()]);
      await vi.advanceTimersByTimeAsync(100);
      await both;
      expect(starts).toEqual([0, 100]);
    });
  }

  it("maxRetries = 0 gives up on the first 429 instead of the limiter default of one retry", async () => {
    const l = new RpcLimiter({ minIntervalMs: 100 });
    let calls = 0;
    const conn = paceConnection({ async getParsedTransactions() { calls++; throw rateLimited(); } }, l, 0);
    const p = conn.getParsedTransactions().catch((e: Error) => e);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(((await p) as Error).message).toMatch(/^429/);
    expect(calls).toBe(1);
    expect(l.rateLimited).toBe(1);
  });
});
