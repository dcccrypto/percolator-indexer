// Killers for hand mutants of src/lib/rpcLimiter.ts that survived every other limiter test file at 7fd55fd.
// Each pins retry or pacing behaviour on vitest fake timers (the limiter's real defaults: Date.now + setTimeout).
// A non-429 classed as a rate limit is retried and stalls catch-up; a lost backoff or an extra pace hammers the RPC.
import { describe, it, expect, vi, afterEach } from "vitest";
import { RpcLimiter, isRateLimitError, paceConnection } from "../../src/lib/rpcLimiter.js";

const T0 = 1_700_000_000_000;
const TEN_MIN = 600_000;

afterEach(() => { vi.useRealTimers(); });

function fakeLimiter(minIntervalMs = 100) {
  vi.useFakeTimers({ now: T0 });
  return new RpcLimiter({ minIntervalMs });
}

/**
 * Start `p()` and advance fake time in 25 ms steps until it settles (10 s cap).
 * Returns the fake time advanced (monotonic, unaffected by setSystemTime steps) and the outcome.
 */
async function settle<T>(p: () => Promise<T>) {
  let out: { ok: boolean; v?: T; e?: unknown } | undefined;
  p().then((v) => { out = { ok: true, v }; }, (e) => { out = { ok: false, e }; });
  let advanced = 0;
  await vi.advanceTimersByTimeAsync(0);
  while (!out && advanced < 10_000) { await vi.advanceTimersByTimeAsync(25); advanced += 25; }
  return { advanced, out };
}

const http429 = () => new Error("429 Too Many Requests: rate limited");

describe("non-429 errors are not retried", () => {
  it("I07: other 4xx codes and statuses are not rate limits", async () => {
    for (const e of [{ code: 403 }, { status: 404 }, { code: 400 }, Object.assign(new Error("Unauthorized"), { status: 401 })]) {
      expect(isRateLimitError(e)).toBe(false);
    }
    const l = fakeLimiter();
    let calls = 0;
    const r = await settle(() => l.run(async () => { calls++; throw Object.assign(new Error("Forbidden"), { status: 403 }); }));
    expect(r.out?.ok).toBe(false);
    expect(calls).toBe(1);
    expect(l.rateLimited).toBe(0);
  });

  it("I09: a message starting with a longer number (4290...) is not a rate limit", async () => {
    expect(isRateLimitError(new Error("4290 slots behind"))).toBe(false);
    expect(isRateLimitError(new Error("  42900: block not available"))).toBe(false);
    const l = fakeLimiter();
    let calls = 0;
    await settle(() => l.run(async () => { calls++; throw new Error("4290 slots behind"); }));
    expect(calls).toBe(1);
    expect(l.rateLimited).toBe(0);
  });

  it("I19: 'responded with 4290' is not a rate limit", async () => {
    expect(isRateLimitError(new Error("Server responded with 4290 bytes"))).toBe(false);
    const l = fakeLimiter();
    let calls = 0;
    await settle(() => l.run(async () => { calls++; throw new Error("Server responded with 4290 bytes"); }));
    expect(calls).toBe(1);
    expect(l.rateLimited).toBe(0);
  });
});

describe("a backwards clock step never drops a pending 429 backoff", () => {
  it("C03: step inside the call that 429s; the next caller still waits the full backoff", async () => {
    const l = fakeLimiter(125);
    await settle(() => l.run(async () => 1));
    let failed = false;
    const first = await settle(() => l.run(async () => {
      vi.setSystemTime(Date.now() - TEN_MIN); // NTP step while the request is in flight
      failed = true;
      throw http429();
    }, 0));
    expect(failed).toBe(true);
    expect(first.out?.ok).toBe(false);
    const next = await settle(() => l.run(async () => 2));
    expect(next.out?.v).toBe(2);
    expect(next.advanced).toBeGreaterThanOrEqual(500); // default baseBackoffMs, not just the 125 ms interval
    expect(next.advanced).toBeLessThanOrEqual(500 + 125 + 25); // and not the size of the step
  });

  it("C06: step after the 429, before the next call; the remaining backoff is kept", async () => {
    const l = fakeLimiter(125);
    const first = await settle(() => l.run(async () => { throw http429(); }, 0));
    expect(first.out?.ok).toBe(false);
    vi.setSystemTime(Date.now() - 1_000);
    const next = await settle(() => l.run(async () => 2));
    expect(next.out?.v).toBe(2);
    expect(next.advanced).toBeGreaterThanOrEqual(500);
    expect(next.advanced).toBeLessThanOrEqual(500 + 125 + 25);
  });
});

describe("a backwards step right after an unpaced first call does not stall", () => {
  it("C07: one call (no sleep), 10-minute step back, next call waits at most one interval", async () => {
    const l = fakeLimiter(100);
    const a = await settle(() => l.run(async () => 1));
    expect(a.advanced).toBe(0);
    vi.setSystemTime(Date.now() - TEN_MIN);
    const b = await settle(() => l.run(async () => 2));
    expect(b.out?.v).toBe(2); // mutant: still sleeping 600 100 ms at the 10 s cap
    expect(b.advanced).toBeLessThanOrEqual(100);
  });
});

describe("paceConnection leaves non-history methods unpaced", () => {
  it("X04: getAccountInfo calls start together and a 429 from another unpaced method (getSlot) is rethrown, not retried", async () => {
    const l = fakeLimiter(100);
    const starts: number[] = [];
    let n = 0;
    const p = paceConnection({
      async getAccountInfo() { starts.push(Date.now()); return 1; },
      async getSlot() { n++; throw http429(); },
    }, l);
    const r = await settle(() => Promise.all([p.getAccountInfo(), p.getAccountInfo(), p.getAccountInfo()]));
    expect(r.out?.ok).toBe(true);
    expect(starts).toEqual([T0, T0, T0]);
    const s = await settle(() => p.getSlot());
    expect(s.out?.ok).toBe(false);
    expect(n).toBe(1);
    expect(l.rateLimited).toBe(0);
  });
});
