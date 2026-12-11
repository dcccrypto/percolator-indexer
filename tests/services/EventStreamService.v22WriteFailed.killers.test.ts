/**
 * Mutation killers for the stream-side v22_events write-failed path in EventStreamService.handle()
 * (report IDX-REPORT-ESSWRITEFAILEDMUT, measured at 9db52dd). Survivors of v22WriteFailed + lastBranches killed here:
 *  - E20 / E22: a tx whose instruction-event write AND log-event write both fail. The record must name both failures
 *    (one row, error joined with "; ") and carry the first named slab (the instruction events' slab).
 *  - E13: the record must be durable BEFORE the handler rejects (a non-awaited record races the failure).
 *  - E14: if recordSkippedSignatures ever throws, the handler must still reject (never resolve on a v22 write failure).
 *  - E03: the stream retries the instruction write exactly 3 times (bounded; the pinned test only says >= 3).
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { Keypair } from "@solana/web3.js";
import { encodeBase58 } from "../../src/lib/base58.js";

const PROGRAM = vi.hoisted(() => "ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB");
const st = vi.hoisted(() => ({
  logStatus: "ok" as string,
  v22Calls: 0,
  recordDone: false,
  recordMode: "ok" as "ok" | "slow" | "throw",
}));
const recordSkipped = vi.hoisted(() => vi.fn());

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return {
    ...actual,
    config: { ...actual.config, allProgramIds: [PROGRAM] },
    createLogger: () => ({ info: vi.fn(), warn: vi.fn(), debug: vi.fn(), error: vi.fn() }),
    eventBus: { publish: vi.fn(), emit: vi.fn(), on: vi.fn() },
    getNetwork: vi.fn(() => "devnet"),
    getSupabase: vi.fn(() => ({
      from: (t: string) => ({
        upsert: () => { if (t === "v22_events") st.v22Calls++; return Promise.resolve({ error: { code: "XX000", message: "connection reset" } }); },
      }),
    })),
    withRetry: vi.fn(async (fn: () => Promise<unknown>) => fn()),
    captureException: vi.fn(),
  };
});
vi.mock("../../src/db/insertTradeRow.js", () => ({ insertTradeRows: vi.fn(async () => []), tradeKey: () => "k" }));
vi.mock("../../src/services/v22LogEvents.js", () => ({
  recordV22LogEvents: vi.fn(async () => ({ status: st.logStatus, rows: 2, slab: "LOGSLAB" })),
}));
vi.mock("../../src/lib/skippedSignatures.js", () => ({
  recordSkippedSignatures: (...a: unknown[]) => {
    recordSkipped(...a);
    if (st.recordMode === "throw") return Promise.reject(new Error("record sink down"));
    if (st.recordMode === "slow") return new Promise<void>((r) => setTimeout(() => { st.recordDone = true; r(); }, 20));
    st.recordDone = true;
    return Promise.resolve();
  },
}));

import { EventStreamService } from "../../src/services/EventStreamService.js";

const SLAB = Keypair.generate().publicKey.toBase58();
const U = Keypair.generate().publicKey.toBase58();
const ixData = encodeBase58(new Uint8Array([116])); // InitInsuranceUnits: one non-fill v2.2 instruction event on SLAB

function run(sig: string): Promise<unknown> {
  const parsed = {
    signature: sig, slot: 9, blockTime: 1_790_000_000,
    transaction: { signatures: [sig], message: { instructions: [{ programId: PROGRAM, accounts: [U, SLAB, U, U, U, U, U, U], data: ixData }] } },
    meta: { err: null, logMessages: null, innerInstructions: [] },
  };
  const svc = new EventStreamService({ ws: { sub: () => {}, onNotification: () => {}, close: () => {}, isOpen: true } as any, programId: PROGRAM, connection: { getAccountInfo: vi.fn(async () => null) } as any, autoIndex: true, knownSlabs: [SLAB] });
  return (svc as any).handle({ jsonrpc: "2.0", method: "transactionNotification", params: { result: parsed, subscription: 1 } });
}

// insertV22EventsWithRetry backs off 250 ms + 500 ms between its 3 attempts (a real 750 ms per test, ~3 s for the file).
// Fake only setTimeout and drive it, so the same ordering is proven without the wait.
// recordDoneAtSettle is read at the instant the handler settles (before any later timer can fire), so E13 sees the true order.
let recordDoneAtSettle = false;
async function settle<T>(p: Promise<T>): Promise<PromiseSettledResult<T>> {
  let out: PromiseSettledResult<T> | undefined;
  const done = p.then(
    (value) => { recordDoneAtSettle = st.recordDone; out = { status: "fulfilled", value }; },
    (reason) => { recordDoneAtSettle = st.recordDone; out = { status: "rejected", reason }; },
  );
  for (let i = 0; i < 200 && !out; i++) await vi.advanceTimersByTimeAsync(50);
  await done;
  return out!;
}
async function rejection(p: Promise<unknown>): Promise<unknown> {
  const r = await settle(p);
  if (r.status === "fulfilled") throw new Error("expected the handler to reject");
  return r.reason;
}

describe("stream v22 write-failed killers", { timeout: 60_000 }, () => {
  beforeEach(() => { vi.useFakeTimers({ toFake: ["setTimeout"] }); });
  afterEach(() => { vi.useRealTimers(); });
  beforeEach(() => { st.logStatus = "ok"; st.v22Calls = 0; st.recordDone = false; st.recordMode = "ok"; recordSkipped.mockClear(); });

  it("E03: the instruction-event write is tried exactly 3 times", async () => {
    expect(await rejection(run("SIGRETRY"))).toBeInstanceOf(Error);
    expect(st.v22Calls).toBe(3);
  });

  it("E20/E22: instruction AND log writes fail -> one record naming both, slab = the instruction events' slab", async () => {
    st.logStatus = "write_failed";
    expect(((await rejection(run("SIGTWO"))) as Error).message).toContain(
      "v22 instruction events (1) write failed after retries; v22 log events (2) write failed (not retried) for SIGTWO",
    );
    expect(recordSkipped).toHaveBeenCalledTimes(1);
    expect(recordSkipped).toHaveBeenCalledWith([{
      signature: "SIGTWO", source: "v22-events", slab: SLAB,
      error: "v22 instruction events (1) write failed after retries; v22 log events (2) write failed (not retried)",
    }]);
  });

  it("E13: the record is durable before the handler rejects", async () => {
    st.recordMode = "slow";
    const err = await rejection(run("SIGSLOW"));
    expect(err).toBeInstanceOf(Error);
    expect(recordDoneAtSettle).toBe(true);
  });

  it("E14: a throwing record sink still leaves the handler rejecting", async () => {
    st.recordMode = "throw";
    expect(((await rejection(run("SIGSINK"))) as Error).message).toMatch(/v22 instruction events \(1\) write failed after retries for SIGSINK/);
    expect(recordSkipped).toHaveBeenCalledTimes(1);
  });
});
