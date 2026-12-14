// Killers for hand mutants of src/lib/rpcLimiter.ts that survived every other limiter test file at 7fd55fd
// (report: ~/agent-worker/reports/idx-rpclimiter-retrymut-20261214). Each pins retry or pacing behaviour on fake timers:
// a non-429 that is classed as a rate limit gets retried and stalls catch-up; a missed one hammers the free RPC.
import { describe, it, expect, vi, afterEach } from "vitest";
import { RpcLimiter, isRateLimitError } from "../../src/lib/rpcLimiter.js";

afterEach(() => { vi.useRealTimers(); });

/** Limiter on vitest fake timers (real default sleep = setTimeout, clock = Date.now). */
function fakeLimiter(opts: Partial<ConstructorParameters<typeof RpcLimiter>[0]> = {}) {
  vi.useFakeTimers({ now: 0 });
  return new RpcLimiter({ minIntervalMs: 100, ...opts });
}

/** Run `fn` through the limiter, advancing fake time until it settles. Returns call start times and the outcome. */
async function drive<T>(l: RpcLimiter, fn: (n: number) => Promise<T>, maxRetries?: number) {
  const starts: number[] = [];
  let settled: { ok: true; v: T } | { ok: false; e: unknown } | undefined;
  l.run(() => { starts.push(Date.now()); return fn(starts.length); }, maxRetries)
    .then((v) => { settled = { ok: true, v }; }, (e) => { settled = { ok: false, e }; });
  for (let i = 0; i < 200 && !settled; i++) await vi.advanceTimersByTimeAsync(50);
  return { starts, settled: settled! };
}

describe("isRateLimitError: other 4xx codes are not rate limits (I07)", () => {
  it("403 / 404 / 400 codes and statuses are not retried", async () => {
    for (const e of [{ code: 403 }, { status: 404 }, { code: 400 }, Object.assign(new Error("forbidden"), { status: 401 })]) {
      expect(isRateLimitError(e)).toBe(false);
    }
    const l = fakeLimiter();
    const { starts, settled } = await drive(l, async () => { throw Object.assign(new Error("Forbidden"), { status: 403 }); });
    expect(settled.ok).toBe(false);
    expect(starts).toEqual([0]); // one attempt, no 500 ms backoff retry
    expect(l.rateLimited).toBe(0);
  });
});

describe("isRateLimitError: a leading number that only starts with 429 is not a rate limit (I09)", () => {
  it("'4290 ...' at the start of a message is not retried", async () => {
    expect(isRateLimitError(new Error("4290 blocks behind"))).toBe(false);
    expect(isRateLimitError(new Error("  42900: slot not available"))).toBe(false);
    const l = fakeLimiter();
    const { starts } = await drive(l, async () => { throw new Error("4290 blocks behind"); });
    expect(starts).toEqual([0]);
    expect(l.rateLimited).toBe(0);
  });
});
