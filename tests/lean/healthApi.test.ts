/** /health and /ready as the API serves them (the pure rules are in health.test.ts): the wiring, the failing-fetch reason, scanned signatures as progress. */
import http from "node:http";
import { afterEach, describe, expect, it } from "vitest";
import { createApi } from "../../src/lean/api.js";
import { Progress } from "../../src/lean/health.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";

const servers: http.Server[] = [];
afterEach(() => { for (const s of servers.splice(0)) s.close(); });

function boot(over: Partial<Record<string, unknown>> = {}, t0 = 1_700_000_000_000) {
  const clock = { t: t0 };
  const store = new LocalLeanStore(":memory:");
  const indexer: any = { lastPass: t0, lastSlot: 5, passes: 3, lastErr: "", behind: false, socket: null, complete: () => true, staleMs: 300_000, requestsLastMinute: () => 0, scanned: 0, failing: false, ...over };
  const progress = new Progress(t0);
  const snap = () => [indexer.passes, indexer.lastSlot, indexer.scanned];
  const api = createApi({ store, data: null, indexer, coreRules: "rewrite-v1", corsOrigins: ["*"], now: () => clock.t, health: { startedAt: t0, progress, snap, staleMs: 300_000 } });
  const srv = http.createServer(api); servers.push(srv);
  const ready = new Promise<number>((r) => srv.listen(0, "127.0.0.1", () => r((srv.address() as { port: number }).port)));
  const get = async (path: string) => { const port = await ready; return new Promise<{ code: number; body: any }>((resolve) => http.get({ port, host: "127.0.0.1", path }, (res) => { let s = ""; res.on("data", (c) => (s += c)); res.on("end", () => resolve({ code: res.statusCode!, body: JSON.parse(s) })); })); };
  return { clock, indexer, progress, get, store };
}

describe("/health and /ready through the API", () => {
  it("a fresh, complete indexer is healthy and ready", async () => {
    const x = boot(); x.store.setMeta("backfilled", "1");
    expect((await x.get("/health")).code).toBe(200);
    const r = await x.get("/ready"); expect(r.code).toBe(200); expect(r.body.ready).toBe(true);
  });
  it("a long first catch-up that decodes (rows move) stays healthy and is not ready", async () => {
    const x = boot({ lastPass: 0, passes: 0, behind: true });
    for (let i = 0; i < 12; i++) { x.clock.t += 60_000; x.indexer.lastSlot += 10; await x.get("/health"); x.clock.t += 600; } // 12 min of progress
    const h = await x.get("/health"); expect(h.code).toBe(200); expect(h.body.status).toBe("catching-up");
    const r = await x.get("/ready"); expect(r.code).toBe(503); expect(r.body.reasons.join(" ")).toMatch(/backfill|no pass/);
  });
  it("a catch-up that only skips signatures it already has (restored database) is progress too", async () => {
    const x = boot({ lastPass: 0, passes: 0, behind: true });
    for (let i = 0; i < 12; i++) { x.clock.t += 60_000; x.indexer.scanned += 1000; await x.get("/health"); x.clock.t += 600; }
    expect((await x.get("/health")).code).toBe(200);
  });
  it("nothing moves for 5 minutes and no pass: 503", async () => {
    const x = boot({ lastPass: 0, passes: 0, behind: true });
    x.clock.t += 6 * 60_000;
    expect((await x.get("/health")).code).toBe(503);
  });
  it("a transaction that cannot be fetched makes the data not ready even when the last pass is fresh", async () => {
    const x = boot({ failing: true }); x.store.setMeta("backfilled", "1");
    const r = await x.get("/ready"); expect(r.code).toBe(503); expect(r.body.reasons.join(" ")).toMatch(/cannot be fetched/);
    expect((await x.get("/health")).code).toBe(200); // the process is alive
  });
  it("a slower safety pass raises the stale limit with it", async () => {
    const x = boot({ staleMs: 750_000 }); x.store.setMeta("backfilled", "1");
    x.clock.t += 6 * 60_000; // older than 5 minutes, younger than the limit that follows LEAN_SAFETY_PASS_MS
    expect((await x.get("/health")).code).toBe(200);
  });
  // the site shows no 24 h volume of any market unless /health says "ok": a gap hides the figures only while it can be inside their day
  it("a transaction given up on makes /health degraded for that day, not for good; the mark and its count stay", async () => {
    for (const mark of ["skipped:5abcSignature", "skipped:listing:dex"]) {
      const x = boot(); x.store.setMeta("backfilled", "1");
      x.store.setMeta(mark, "why"); x.store.setMeta("lastSkip", String(x.clock.t)); // as live.ts writes them when it gives up
      x.clock.t += 86_400_000; x.indexer.lastPass = x.clock.t;
      expect((await x.get("/health")).body).toMatchObject({ status: "degraded", skippedSignatures: 1 });
      expect((await x.get("/ready")).body.reasons.join(" ")).toMatch(/given up/);
      x.clock.t += 1_000; x.indexer.lastPass = x.clock.t;
      expect((await x.get("/health")).body).toMatchObject({ status: "ok", skippedSignatures: 1 });
      expect((await x.get("/ready")).code).toBe(200);
      expect(x.store.skipped()).toBe(1);
    }
  });
});

describe("listing gaps in /health", () => {
  it("each listing on record counts once, a single transaction does not; the status is what the marks make it", async () => {
    const x = boot(); x.store.setMeta("backfilled", "1");
    expect((await x.get("/health")).body).toMatchObject({ status: "ok", listingGaps: 0, listingGap: null });
    x.store.setMeta("gap:listing:all sources", "2027-01-01T00:00:00.000Z");
    x.store.setMeta("skipped:5abcSignature", "why");
    x.store.setMeta("skipped:listing:all sources", "2027-01-01T01:00:00.000Z");
    x.store.setMeta("skipped:listing:SomeProgram", "2027-01-01T02:00:00.000Z");
    x.clock.t += 1_000; x.indexer.lastPass = x.clock.t;
    expect((await x.get("/health")).body).toMatchObject({ status: "ok", skippedSignatures: 3, listingGaps: 2,
      listingGap: "taken although not whole: SomeProgram at 2027-01-01T02:00:00.000Z, all sources at 2027-01-01T01:00:00.000Z; rows may be missing" });
  });
});
