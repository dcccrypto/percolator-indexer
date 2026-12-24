/**
 * Stream-path leg_index must match the poll and webhook paths, or one fill gets two rows (double-counted
 * volume / fees) or a later leg collides on (sig, asset, leg) and is dropped.
 *
 * Pinned here:
 * - every parsed fill holds its tx-wide leg number even when it writes no row (zero fill, strict CPI skip,
 *   no slab price);
 * - a CPI fill's in-instruction legPos is not its leg number;
 * - the emit key carries the full (88-char) signature;
 * - the real tradeKey separates sig / asset / leg without Postgres (trade-dedup-195.realpg skips itself
 *   when no PG binaries are present).
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import { eventBus } from "@percolatorct/shared";

const m = vi.hoisted(() => ({
  fills: vi.fn(), liqs: vi.fn(), readMark: vi.fn(), resolveCpi: vi.fn(), skipped: vi.fn(), insertRows: vi.fn(),
}));
vi.mock("../../src/parsers/lotScale.js", async (orig) => {
  const actual = await orig<typeof import("../../src/parsers/lotScale.js")>();
  return { ...actual, resolveLotExp: async (s: string, a: number) => actual.knownLotExp(s, a) ?? 0 };
});
vi.mock("../../src/parsers/percolatorTxParser.js", async (orig) => ({
  parsePercolatorFills: m.fills,
  parsePercolatorLiquidations: m.liqs,
  computeFeeUsd: (await orig<typeof import("../../src/parsers/percolatorTxParser.js")>()).computeFeeUsd,
}));
vi.mock("../../src/parsers/markPrice.js", () => ({ readMarkPriceE6: m.readMark }));
vi.mock("../../src/parsers/v22Events.js", () => ({ decodeV22Events: () => [], rawInstructionsFromParsedTx: () => [] }));
vi.mock("../../src/services/v22LogEvents.js", () => ({ recordV22LogEvents: vi.fn() }));
vi.mock("../../src/parsers/matcherFill.js", () => ({ resolveCpiLeg: m.resolveCpi }));
vi.mock("../../src/lib/matcherCtx.js", () => ({ makeMatcherContextReader: () => vi.fn() }));
vi.mock("../../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: m.skipped }));
vi.mock("../../src/blocklist.js", () => ({ isBlockedSlab: () => false }));
vi.mock("../../src/db/insertTradeRow.js", () => ({
  insertTradeRows: m.insertRows,
  tradeKey: (r: any) => `${r.tx_signature}|${r.asset_index}|${r.leg_index}`,
}));

import { EventStreamService } from "../../src/services/EventStreamService.js";

const PROGRAM = "PERC11111111111111111111111111111111111111";
const SLAB = "SLAB1111111111111111111111111111111111111111";
const LONG_SIG = "5".repeat(88);
const fill = (over: Record<string, unknown> = {}) => ({ slabAddress: SLAB, trader: "T1", side: "long", sizeAbs: 500n, priceE6: 2_000_000, assetIndex: 0, ...over });
const cpi = (over: Record<string, unknown> = {}) => fill({ cpi: { e: 1 }, legPos: 0, ...over });

async function run(signature = "SIG1") {
  const ws: any = { sub: vi.fn(), onNotification: () => {} };
  const svc = new EventStreamService({ ws, programId: PROGRAM, connection: {} as any, autoIndex: true, knownSlabs: [SLAB] } as any);
  await (svc as any).handle({ method: "transactionNotification", params: { result: { signature, slot: 7, meta: { err: null, logMessages: [] }, transaction: {} } } });
  return (m.insertRows.mock.calls[0]?.[0] ?? []).map((r: any) => r.leg_index);
}

let emitSpy: ReturnType<typeof vi.spyOn>;
beforeEach(() => {
  vi.clearAllMocks();
  m.liqs.mockReturnValue([]);
  m.readMark.mockResolvedValue(null);
  m.skipped.mockResolvedValue(undefined);
  m.insertRows.mockImplementation(async (rows: any[]) => rows);
  emitSpy = vi.spyOn(eventBus, "emit").mockImplementation((() => true) as any);
});

describe("stream leg numbering: a fill that writes nothing still holds its number", () => {
  it("a zero-fill CPI leg consumes leg 0, the next fill is leg 1", async () => {
    m.fills.mockReturnValue([cpi(), fill({ assetIndex: 1 })]);
    m.resolveCpi.mockResolvedValue({ kind: "skip", reason: "zero-fill", detail: "" });
    expect(await run()).toEqual([1]);
  });

  it("a strict-skipped CPI leg consumes leg 0, the next fill is leg 1", async () => {
    m.fills.mockReturnValue([cpi(), fill({ assetIndex: 1 })]);
    m.resolveCpi.mockResolvedValue({ kind: "skip", reason: "bad-ctx", detail: "x" });
    expect(await run()).toEqual([1]);
  });

  it("a fill skipped for no slab price consumes leg 0, the next fill is leg 1", async () => {
    m.fills.mockReturnValue([fill({ priceE6: 0 }), fill({ assetIndex: 1 })]);
    expect(await run()).toEqual([1]);
  });

  it("a CPI fill is numbered by tx position, not by its legPos inside the instruction", async () => {
    m.fills.mockReturnValue([fill(), cpi({ assetIndex: 0, legPos: 0 })]);
    m.resolveCpi.mockResolvedValue({ kind: "fill", exact: true, sizeValue: 9n, priceE6: 3_000_000n });
    expect(await run()).toEqual([0, 1]);
  });
});

describe("stream emit key", () => {
  it("emits a written fill for a full-length (88-char) signature", async () => {
    m.fills.mockReturnValue([fill()]);
    await run(LONG_SIG);
    expect(emitSpy).toHaveBeenCalledWith("trade.executed", expect.objectContaining({ slabAddress: SLAB }));
  });
});

describe("real tradeKey (no Postgres needed)", () => {
  it("separates signature, asset and leg, and does not let digits run together", async () => {
    const { tradeKey } = await vi.importActual<typeof import("../../src/db/insertTradeRow.js")>("../../src/db/insertTradeRow.js");
    const k = (s: string, a: number, l: number) => tradeKey({ tx_signature: s, asset_index: a, leg_index: l });
    const keys = [k("S", 0, 0), k("S", 1, 0), k("S", 0, 1), k("T", 0, 0), k("S", 1, 23), k("S", 12, 3)];
    expect(new Set(keys).size).toBe(keys.length);
  });
});
