/**
 * Mutation killers for readMarkPriceFromSlab (report IDX-REPORT-READMARKPRICESANITYMUT, base 7fd55fd).
 *
 * The asset-index bound in readAssetEffectivePriceE6 (markPrice.ts) is what keeps an asset the market does not
 * have from being priced at whatever bytes sit at its would-be slot offset. The sibling readMarkPrice tests mock
 * that parser, and the parser's own tests only use exact-length v2.1 accounts where the wrong offset happens to be
 * out of range, so both bound mutants survived:
 *   A6 `assetIndex < 0` -> `< -1`: on a v2.1 (VERSION 18) market, asset -1's effective_price offset is byte 74,
 *      inside the market header, so a plausible u64 there became the stored fill price.
 *   A7 `assetIndex >= slotCount` -> `>`: on an account with a partial trailing slot (non-strict length), asset
 *      slotCount's effective_price offset is in range, so those bytes became the stored fill price.
 * Both run through the real parsers on slabs stamped from the SDK layout tables (no parser mocks).
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import { LAYOUT_V21, LAYOUT_V22 } from "@percolatorct/sdk";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, config: { ...actual.config, allProgramIds: [] }, getConnection: vi.fn(), withRetry: vi.fn(async (fn: () => Promise<unknown>) => fn()) };
});
vi.mock("../../src/db/insertTradeRow.js", () => ({ insertTradeRow: vi.fn(), insertTradeRows: vi.fn(), tradeKey: vi.fn() }));
vi.mock("../../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: vi.fn(), assertSkippedSignatureSinkReady: vi.fn() }));

import { TradeIndexerPolling } from "../../src/services/TradeIndexer.js";
import { readAssetEffectivePriceE6 } from "../../src/parsers/markPrice.js";
import { resetLotExpCache } from "../../src/parsers/lotScale.js";
import { buildMarket } from "../helpers/v22Fixtures.js";

const SYN = "11111111111111111111111111111111";
const PRICE_E6 = 84_250_000n;
const read = (data: Uint8Array, asset: number): Promise<number> =>
  (new TradeIndexerPolling() as any).readMarkPriceFromSlab({ getAccountInfo: async () => ({ data: Buffer.from(data) }) }, SYN, asset);
/** Byte offset of asset `a`'s effective_price if the slot arithmetic were applied without the bound. */
const effOff = (L: typeof LAYOUT_V22, a: number) => L.marketGroupOff + L.marketGroupLen + a * L.assetSlotStride + L.wrapperSlotLen + L.assetState.effectivePrice;

describe("readMarkPriceFromSlab: an asset the market does not have is never priced (mutation killers)", () => {
  beforeEach(() => resetLotExpCache());

  it("A6: asset -1 on a v2.1 market yields 0, not the header bytes at its would-be offset", async () => {
    const L = LAYOUT_V21 as unknown as typeof LAYOUT_V22;
    const d = buildMarket(L, { slots: 1 });
    const off = effOff(L, -1);
    expect(off).toBeGreaterThanOrEqual(0); // the precondition that made the mutant reachable: inside the account
    new DataView(d.buffer, d.byteOffset, d.byteLength).setBigUint64(off, PRICE_E6, true);
    expect(readAssetEffectivePriceE6(d, 0)).toBeNull(); // asset 0 itself has no booked price
    expect(readAssetEffectivePriceE6(d, -1)).toBeNull();
    expect(await read(d, -1)).toBe(0);
  });

  it("A7: asset slotCount on an account with a partial trailing slot yields 0, not the tail bytes", async () => {
    const L = LAYOUT_V22;
    const full = buildMarket(L, { slots: 1 });
    const off = effOff(L, 1);
    const d = new Uint8Array(off + 8); // one whole slot + a partial one long enough to reach effective_price
    d.set(full);
    new DataView(d.buffer, d.byteOffset, d.byteLength).setBigUint64(off, PRICE_E6, true);
    expect(d.length).toBeLessThan(full.length + L.assetSlotStride); // slotCount stays 1
    expect(readAssetEffectivePriceE6(d, 1)).toBeNull();
    expect(await read(d, 1)).toBe(0);
  });

  it("control: the same bytes at a real slot are priced (the fixtures are readable, so a 0 above is the bound)", async () => {
    const L = LAYOUT_V22;
    const d = buildMarket(L, { slots: 2 });
    new DataView(d.buffer, d.byteOffset, d.byteLength).setBigUint64(effOff(L, 1), PRICE_E6, true);
    expect(readAssetEffectivePriceE6(d, 1)).toBe(Number(PRICE_E6));
    expect(await read(d, 1)).toBe(84.25);
  });
});
