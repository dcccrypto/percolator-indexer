/** Recorder side of the Launcher listing: the market row goes in "unverified"; Activate flips it; no writer = no listing change. */
import { describe, expect, it, vi } from "vitest";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});

import { recordLeanTransaction, type LeanRecorderDeps } from "../../src/services/leanRecorder.js";
import { CORE, LAUNCHER, bytes, coreIx, key, le64, log64, programs, synthTx, type SynthIx } from "./synth.js";

const market = key("NewMkt"), record = key("LRecord");
const deps = (): LeanRecorderDeps & { status: Array<[string, string]> } => {
  const status: Array<[string, string]> = [];
  return {
    status,
    insertMarketRow: vi.fn(async () => "inserted" as const),
    insertTradeRows: vi.fn(async (r) => r.map(() => ({}))),
    insertLeanEvents: vi.fn(async (r) => r.length),
    upsertLpVaultEvents: vi.fn(async () => undefined),
    setMarketStatus: vi.fn(async (s, st) => { status.push([s, st]); return true; }),
  };
};
const activate: SynthIx = { program: LAUNCHER, depth: 1, accounts: [key("Cfg"), record, market, key("A"), key("B")], data: Uint8Array.from([3]), logs: [log64(93, 7, 0, 0, 0)] };

describe("recordLeanTransaction: Launcher listing", () => {
  it("Activate sets the markets row active", async () => {
    const d = deps();
    const r = await recordLeanTransaction(synthTx([activate]), programs, () => undefined, d);
    expect(d.status).toEqual([[market, "active"]]);
    expect(r.marketStatusApplied).toBe(1);
  });
  it("a caller without the status writer records the event and lists nothing", async () => {
    const d = deps();
    delete d.setMarketStatus;
    const r = await recordLeanTransaction(synthTx([activate]), programs, () => undefined, d);
    expect(r.marketStatusApplied).toBe(0);
    expect(d.insertLeanEvents).toHaveBeenCalled();
  });
});
void CORE; void bytes; void coreIx; void le64;
