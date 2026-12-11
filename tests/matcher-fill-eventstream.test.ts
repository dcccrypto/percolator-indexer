/** #213 / #221 on the event-stream path, real jsonParsed transactions. */
import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { readFileSync } from "node:fs";

const PROGRAM = "ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB";
const rowsOut: any[] = [];
const recordSkipped = vi.fn(async () => undefined);
// These tests are about sizes/prices/dedup, not lot scale: a cold lot_exp cache reads as lot 0 here (the pre-fix
// behaviour) instead of triggering a slab read. The cold-cache behaviour is covered in tests/lotScale-coldCache-*.test.ts.
vi.mock("../src/parsers/lotScale.js", async (orig) => {
  const actual = await orig<typeof import("../src/parsers/lotScale.js")>();
  return { ...actual, resolveLotExp: async (s: string, a: number) => actual.knownLotExp(s, a) ?? 0 };
});
vi.mock("../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: (...a: unknown[]) => recordSkipped(...(a as [])) }));
vi.mock("../src/db/insertTradeRow.js", () => ({
  tradeKey: (r: any) => `${r.tx_signature}|${r.asset_index}|${r.leg_index}`,
  insertTradeRows: vi.fn(async (rows: any[]) => { rowsOut.push(...rows); return rows; }),
}));
// Cold-importing @percolatorct/shared pulls in Sentry (5-30 s under load, 99 % of this file's wall time). Only the leaf modules
// this path uses are real (decodeBase58, parseTradeSize, withRetry, eventBus); everything else is a stub that records a hit, and afterEach fails the case if any stub or the logger error/warn was reached.
const stubHits = vi.hoisted(() => [] as string[]);
vi.mock("@percolatorct/shared", async () => {
  const { decodeBase58, parseTradeSize } = await import("@percolatorct/shared/dist/utils/binary.js");
  const { withRetry } = await import("@percolatorct/shared/dist/retry.js");
  const { eventBus } = await import("@percolatorct/shared/dist/services/events.js");
  const quiet = () => undefined;
  const unreached = (name: string) => () => { stubHits.push(name); throw new Error(`@percolatorct/shared.${name} is not available in this test`); };
  return {
    decodeBase58, parseTradeSize, withRetry, eventBus,
    createLogger: () => ({ debug: quiet, info: quiet, warn: () => { stubHits.push("log.warn"); }, error: () => { stubHits.push("log.error"); } }),
    captureException: quiet, sendCriticalAlert: quiet, sendInfoAlert: quiet, initSentry: quiet,
    config: {}, getSupabase: unreached("getSupabase"), getConnection: unreached("getConnection"),
    getPrimaryConnection: unreached("getPrimaryConnection"), getFallbackConnection: unreached("getFallbackConnection"),
    createAtlasWs: unreached("createAtlasWs"),
  };
});
import { EventStreamService } from "../src/services/EventStreamService.js";

const fx = (n: string) => JSON.parse(readFileSync(new URL(`./fixtures/tradecpi/${n}.json`, import.meta.url), "utf8"));

// Settles on the service's own handle() promise (the ws callback swallows it), not on a sleep. `drive` (fake-timer tests)
// advances the clock while handle() is waiting on its retry backoff.
async function run(f: any, getAccountInfo: any, drive?: () => Promise<unknown>) {
  let cb: (m: any) => void = () => {};
  const ws: any = { sub: () => {}, onNotification: (c: any) => { cb = c; }, close: () => {}, isOpen: true };
  const wrapperIx = f.tx.transaction.message.instructions.find((i: any) => i.programId === PROGRAM && i.data.length > 100);
  const svc = new EventStreamService({ ws, programId: PROGRAM, connection: { getAccountInfo } as any, autoIndex: true, knownSlabs: [wrapperIx.accounts[1]] });
  const handled: Promise<unknown>[] = [];
  const handle = (svc as any).handle.bind(svc);
  (svc as any).handle = (m: any) => { const p = handle(m); handled.push(p); return p; };
  await svc.start();
  cb({ method: "transactionNotification", params: { result: f.tx } });
  expect(handled).toHaveLength(1);
  await Promise.all([drive?.(), ...handled]);
  return rowsOut.splice(0);
}

describe("event stream: TradeCpi rows", () => {
  beforeEach(() => { stubHits.length = 0; rowsOut.length = 0; recordSkipped.mockClear(); });
  afterEach(() => { vi.useRealTimers(); expect(stubHits).toEqual([]); });

  it("partial fill: executed size and booked price; the slab is never read", async () => {
    const f = fx("partial");
    const get = vi.fn(async () => ({ data: Buffer.from(f.ctxReturnHex.padEnd(640, "0"), "hex") }));
    const rows = await run(f, get);
    expect(rows).toEqual([expect.objectContaining({ size: "483", price: 13.861751, side: "short", size_provenance: "matcher_exact" })]);
    expect(get).toHaveBeenCalledTimes(1);
  });

  it("zero fill: no row", async () => {
    const get = vi.fn(async () => null);
    expect(await run(fx("zeroNoMatcherCall"), get)).toEqual([]);
    expect(get).not.toHaveBeenCalled();
  });

  it("context overwritten: matcher-requested size at the booked price, nothing recorded as skipped", async () => {
    const f = fx("issue213Partial");
    const other = fx("full");
    const rows = await run(f, vi.fn(async () => ({ data: Buffer.from(other.ctxReturnHex.padEnd(640, "0"), "hex") })));
    expect(rows).toEqual([expect.objectContaining({ size: "822500", price: 121.580511, size_provenance: "matcher_request_upper_bound" })]);
    expect(recordSkipped).not.toHaveBeenCalled();
  });

  it("strict mode: no row, signature recorded", async () => {
    process.env.TRADECPI_UNVERIFIED_SIZE = "skip";
    try {
      expect(await run(fx("issue213Partial"), vi.fn(async () => null))).toEqual([]);
      expect(recordSkipped).toHaveBeenCalledTimes(1);
    } finally { delete process.env.TRADECPI_UNVERIFIED_SIZE; }
  });

  it("N3: context overwritten and the post-clip request (189226154805) is smaller than the wire size (378397480755): the REQUEST size is written", async () => {
    const f = fx("clipFull");
    const other = fx("full");
    const rows = await run(f, vi.fn(async () => ({ data: Buffer.from(other.ctxReturnHex.padEnd(640, "0"), "hex") })));
    expect(rows.map((r) => r.size)).toEqual(["189226154805"]);
  });

  // The retry backoff (2 x 300 ms) is a hard-coded setTimeout in the service, so these run on a fake clock:
  // the call count, the exact 300 ms spacing between attempts and the written size are all still asserted.
  it("F2: a transport error is retried briefly (2 x 300 ms) and then the exact size is used when a retry succeeds", async () => {
    vi.useFakeTimers();
    const f = fx("partial");
    const t0 = Date.now();
    const at: number[] = [];
    const get = vi.fn(async () => {
      at.push(Date.now() - t0);
      if (at.length === 1) throw new Error("429");
      return { data: Buffer.from(f.ctxReturnHex.padEnd(640, "0"), "hex") };
    });
    const rows = await run(f, get, () => vi.advanceTimersByTimeAsync(600));
    expect(get).toHaveBeenCalledTimes(2);
    expect(at).toEqual([0, 300]);
    expect(Date.now() - t0).toBe(600);
    expect(rows.map((r) => r.size)).toEqual(["483"]);
  });

  it("F2: persistent failures fall back to the post-clip request after the retries", async () => {
    vi.useFakeTimers();
    const f = fx("clipFull");
    const t0 = Date.now();
    const at: number[] = [];
    const get = vi.fn(async () => { at.push(Date.now() - t0); throw new Error("timeout"); });
    const rows = await run(f, get, () => vi.advanceTimersByTimeAsync(600));
    expect(get).toHaveBeenCalledTimes(3);
    expect(at).toEqual([0, 300, 600]);
    expect(Date.now() - t0).toBe(600);
    expect(rows.map((r) => r.size)).toEqual(["189226154805"]);
  });
});
