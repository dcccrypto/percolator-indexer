import { describe, expect, it } from "vitest";
import { healthOf, Progress, readyOf, type HealthIn } from "../../src/lean/health.js";

const T0 = 1_000_000_000_000;
const base = (o: Partial<HealthIn> = {}): HealthIn => ({ now: T0, startedAt: T0 - 10_000, lastPass: T0 - 5_000, progressAt: T0 - 5_000, passes: 10, behind: false, backfilled: "2026-12-24T13:57:56Z", skipped: 0, websocket: "up", ...o });

describe("indexer /health and /ready", () => {
  it("steady state: healthy and ready", () => {
    const i = base();
    expect(healthOf(i)).toMatchObject({ ok: true, status: "ok", lastPassAgeSec: 5 });
    expect(readyOf(i)).toEqual({ ready: true, reasons: [] });
  });
  it("22 Dec: a 39 minute first pass that keeps decoding transactions stays 200 (catching-up), but is not ready", () => {
    const i = base({ now: T0 + 39 * 60_000, startedAt: T0, lastPass: 0, progressAt: T0 + 39 * 60_000 - 8_000, passes: 0, behind: true, backfilled: null });
    expect(healthOf(i)).toMatchObject({ ok: true, status: "catching-up", lastPassAgeSec: null });
    const r = readyOf(i); expect(r.ready).toBe(false); expect(r.reasons.join(" ")).toMatch(/first backfill|no pass finished/);
  });
  it("a catch-up that stops moving for 5 minutes IS stale (503 stays for a stuck process)", () => {
    const i = base({ now: T0 + 6 * 60_000, startedAt: T0, lastPass: 0, progressAt: T0 + 30_000, passes: 0, behind: true, backfilled: null });
    expect(healthOf(i)).toMatchObject({ ok: false, status: "stale" });
  });
  it("a fresh process has one stale window to show its first sign of life", () => {
    expect(healthOf(base({ now: T0 + 200_000, startedAt: T0, lastPass: 0, progressAt: T0, backfilled: null })).ok).toBe(true);
    expect(healthOf(base({ now: T0 + 301_000, startedAt: T0, lastPass: 0, progressAt: T0, backfilled: null })).ok).toBe(false);
  });
  it("steady loop whose last pass is 6 min old and nothing moved: stale (as before)", () => {
    expect(healthOf(base({ lastPass: T0 - 6 * 60_000, progressAt: T0 - 6 * 60_000, startedAt: T0 - 3_600_000 })).status).toBe("stale");
  });
  it("last pass 3 min old but still moving: ok for /health, not ready", () => {
    const i = base({ lastPass: T0 - 180_000, progressAt: T0 - 2_000 });
    expect(healthOf(i).ok).toBe(true); const r = readyOf(i); expect(r.ready).toBe(false); expect(r.reasons[0]).toMatch(/last pass 180s/);
  });
  it("degraded (a transaction given up on) is 200 on /health but not ready", () => {
    const i = base({ skipped: 2 }); expect(healthOf(i)).toMatchObject({ ok: true, status: "degraded" }); expect(readyOf(i).ready).toBe(false);
  });
  it("websocket down: healthy, not ready; websocket off (old stack) does not block", () => {
    expect(readyOf(base({ websocket: "down" })).ready).toBe(false);
    expect(readyOf(base({ websocket: "off" })).ready).toBe(true);
    expect(readyOf(base({ websocket: undefined })).ready).toBe(true);
  });
  it("staleMs can be shortened (drills)", () => {
    expect(healthOf(base({ staleMs: 3_000, now: T0 + 4_000, startedAt: T0, lastPass: 0, progressAt: T0, backfilled: null })).ok).toBe(false);
  });
  it("Progress moves only when the snapshot changes", () => {
    const p = new Progress(T0); p.observe([1, 2, 3], T0 + 10); expect(p.at).toBe(T0 + 10);
    p.observe([1, 2, 3], T0 + 20_000); expect(p.at).toBe(T0 + 10);
    p.observe([1, 2, 4], T0 + 30_000); expect(p.at).toBe(T0 + 30_000);
  });
});
