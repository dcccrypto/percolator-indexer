import { describe, it, expect, vi, afterEach } from "vitest";
import { makeMatcherContextReader } from "../src/lib/matcherCtx.js";

// Narrow mock: src/parsers/matcherFill.ts:31 imports the @percolatorct/shared barrel (sentry, supabase, Solana send utils, alerts),
// which is ~all of this file's cold collect time. The reader under test only needs matcherFill's pure decoders; createLogger is
// only called lazily from the tradecpi summary logger, which this file never reaches. Any other export access throws loudly.
vi.mock("@percolatorct/shared", () => ({
  createLogger: () => ({ info() {}, warn() {}, error() {}, debug() {} }),
}));

/**
 * Pins the per-delivery bounds of the matcher context reader (src/lib/matcherCtx.ts): the deadline
 * check, the per-call timeout and its default, the retry sleep, the read commitment, the error text
 * and the timer cleanup. One webhook delivery shares one deadlineAt (webhook.ts), so a loose bound
 * here lets a delivery keep reading past its 8 s budget.
 */

const ADDR = "11111111111111111111111111111111";
const conn = (fn: unknown) => () => ({ getAccountInfo: fn }) as never;
const hung = () => new Promise(() => {});
const T = Date.UTC(2026, 11, 1, 12, 0, 0);

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("matcher ctx reader deadline and timeout bounds", () => {
  it("treats now == deadlineAt as already past and makes no RPC call", async () => {
    vi.useFakeTimers({ now: T });
    const fn = vi.fn();
    const r = await makeMatcherContextReader(conn(fn), null, { deadlineAt: T })(ADDR);
    expect(r).toEqual({ kind: "error", detail: "deadline exceeded" });
    expect(fn).not.toHaveBeenCalled();
  });

  it("floors the per-call timeout at 1 ms when the deadline passes between the check and the bound", async () => {
    const spy = vi.spyOn(Date, "now");
    spy.mockReturnValueOnce(T).mockReturnValueOnce(T + 50);
    const r = await makeMatcherContextReader(conn(hung), null, { deadlineAt: T + 10 })(ADDR);
    expect(r).toEqual({ kind: "error", detail: "timeout after 1 ms" });
  });

  it("keeps the per-call timeout when the deadline is far away", async () => {
    vi.useFakeTimers({ now: T });
    const p = makeMatcherContextReader(conn(hung), null, { timeoutMs: 30, deadlineAt: T + 60_000 })(ADDR);
    await vi.advanceTimersByTimeAsync(30);
    const r = await Promise.race([p, Promise.resolve("pending")]);
    expect(r).toEqual({ kind: "error", detail: "timeout after 30 ms" });
  });

  it("times a hung read out after the 2000 ms default", async () => {
    vi.useFakeTimers({ now: T });
    const p = makeMatcherContextReader(conn(hung))(ADDR);
    await vi.advanceTimersByTimeAsync(1999);
    expect(await Promise.race([p, Promise.resolve("pending")])).toBe("pending");
    await vi.advanceTimersByTimeAsync(1);
    const r = await Promise.race([p, Promise.resolve("pending")]);
    expect(r).toEqual({ kind: "error", detail: "timeout after 2000 ms" });
  });

  it("does not sleep after the final attempt", async () => {
    const spy = vi.spyOn(globalThis, "setTimeout");
    const fn = vi.fn().mockRejectedValue(new Error("429"));
    await makeMatcherContextReader(conn(fn), null, { retries: 1, retryDelayMs: 77 })(ADDR);
    expect(spy.mock.calls.filter((c) => c[1] === 77)).toHaveLength(1);
    expect(fn).toHaveBeenCalledTimes(2);
  });

  it("honours retryDelayMs: 0 instead of falling back to 300", async () => {
    const spy = vi.spyOn(globalThis, "setTimeout");
    const fn = vi.fn().mockRejectedValueOnce(new Error("x")).mockResolvedValue(null);
    await makeMatcherContextReader(conn(fn), null, { retries: 1, retryDelayMs: 0 })(ADDR);
    expect(spy.mock.calls.some((c) => c[1] === 300)).toBe(false);
    expect(spy.mock.calls.some((c) => c[1] === 0)).toBe(true);
  });

  it("reads the context at confirmed commitment, never processed", async () => {
    const fn = vi.fn(async () => null);
    await makeMatcherContextReader(conn(fn))(ADDR);
    expect((fn.mock.calls[0] as unknown[])[1]).toEqual({ commitment: "confirmed" });
  });

  it("caps the error detail at exactly 200 characters", async () => {
    const msg = "e".repeat(150) + "f".repeat(150);
    const r = await makeMatcherContextReader(conn(async () => { throw new Error(msg); }))(ADDR);
    expect(r).toEqual({ kind: "error", detail: msg.slice(0, 200) });
  });

  it("clears the per-call timer on resolve and on reject", async () => {
    vi.useFakeTimers({ now: T });
    await makeMatcherContextReader(conn(async () => null))(ADDR);
    expect(vi.getTimerCount()).toBe(0);
    await makeMatcherContextReader(conn(async () => { throw new Error("x"); }))(ADDR);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("keeps the initial error text 'unknown' (only reachable with retries < 0, which no caller passes)", async () => {
    const fn = vi.fn();
    const r = await makeMatcherContextReader(conn(fn), null, { retries: -1 })(ADDR);
    expect(r).toEqual({ kind: "error", detail: "unknown" });
    expect(fn).not.toHaveBeenCalled();
  });

  // CLK-1 (open bug, not fixed here): deadlineAt is wall-clock time (webhook.ts sets
  // ctxDeadlineAt = Date.now() + TRADECPI_DELIVERY_BUDGET_MS, default 8000) and the reader compares it
  // with Date.now(). A backward clock step during a delivery moves "now" away from the deadline, so
  // the delivery keeps reading until min(step + budget, reads * 2000 ms): 10 hung reads with a -600 s
  // step take 20 s, not 8 s. extractPriceWithinDeadline and readSlabBytesWithin in webhook.ts share
  // the same wall-clock deadline. A monotonic clock (performance.now, faked below) fixes it; that fix
  // changes what deadlineAt means, so rewrite this test's deadlineAt with it and drop .fails.
  it.fails("CLK-1: a backward clock step does not stretch a delivery past its 8 s budget", async () => {
    vi.useFakeTimers({ now: T, toFake: ["setTimeout", "clearTimeout", "Date", "performance"] });
    const budgetMs = 8000;
    const read = makeMatcherContextReader(conn(hung), null, { deadlineAt: T + budgetMs });
    let done = false;
    void (async () => {
      for (let i = 0; i < 10; i++) await read(ADDR);
      done = true;
    })();
    // monotonic time = sum of fake-timer advances; the wall clock steps back 600 s at 500 ms
    let mono = 0;
    let stepped = false;
    while (!done && mono < 60_000) {
      if (!stepped && mono >= 500) {
        vi.setSystemTime(Date.now() - 600_000);
        stepped = true;
      }
      await vi.advanceTimersByTimeAsync(100);
      mono += 100;
    }
    expect(done).toBe(true);
    expect(mono).toBeLessThanOrEqual(budgetMs + 100);
  });
});
