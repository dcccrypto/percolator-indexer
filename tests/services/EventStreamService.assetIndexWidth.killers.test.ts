/**
 * Stream path: the trades row must carry the parsed fill's asset_index unchanged for every u16. The stream tests
 * only use assets 0 and 1, so masking the value (asset 40000 filed under 7232) passed them (mutation run J-20261214,
 * T15). Same harness as EventStreamService.streamLegIndex.killers.test.ts.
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
vi.mock("../../src/parsers/percolatorTxParser.js", () => ({ parsePercolatorFills: m.fills, parsePercolatorLiquidations: m.liqs }));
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
const U16S = [0, 255, 256, 32767, 32768, 40000, 65535];
const fill = (assetIndex: number) => ({ slabAddress: SLAB, trader: "T1", side: "long", sizeAbs: 500n, priceE6: 2_000_000, assetIndex });

beforeEach(() => {
  vi.clearAllMocks();
  m.liqs.mockReturnValue([]);
  m.readMark.mockResolvedValue(null);
  m.skipped.mockResolvedValue(undefined);
  m.insertRows.mockImplementation(async (rows: any[]) => rows);
  vi.spyOn(eventBus, "emit").mockImplementation((() => true) as any);
});

describe("stream trades rows keep the fill's u16 asset_index", () => {
  it("one row per fill, asset_index equal to the parsed fill's", async () => {
    m.fills.mockReturnValue(U16S.map(fill));
    const ws: any = { sub: vi.fn(), onNotification: () => {} };
    const svc = new EventStreamService({ ws, programId: PROGRAM, connection: {} as any, autoIndex: true, knownSlabs: [SLAB] } as any);
    await (svc as any).handle({ method: "transactionNotification", params: { result: { signature: "SIGW", slot: 7, meta: { err: null, logMessages: [] }, transaction: {} } } });
    const rows = m.insertRows.mock.calls.flatMap((c) => c[0]);
    expect(rows.map((r: any) => [r.asset_index, r.leg_index])).toEqual(U16S.map((v, i) => [v, i]));
  });
});
