import { describe, it, expect, vi, beforeEach } from 'vitest';

// Sanity-guard killers for TradeIndexer.readMarkPriceFromSlab: the price written for every fill the matcher CPI
// does not price. Each test pins one boundary that a mutation run left unchecked by the other readMarkPrice and
// markPrice test files (double lot scaling, a zeroed mark, a fall-through from the v17 path into the v12 byte read).
//
// The v17 fallback follows the #455 rule: "mark fallback uses the asset's own mark_ewma, not asset 0's"
// (readAssetMarkEwmaE6 reads slot N's own oracle-profile mark_ewma_e6). So the EWMA is mocked per asset and the
// tests check that the fill's asset index is the one read.
const mocks = vi.hoisted(() => ({
  effective: vi.fn<(d: Uint8Array, a: number) => number | null>(() => null),
  magic: vi.fn<(d: Uint8Array) => boolean>(() => false),
  ewma: vi.fn<(d: Uint8Array, a: number, p: string) => bigint | null>(() => 0n),
  report: vi.fn(),
  layout: vi.fn<(n: number) => { engineOff: number; engineMarkPriceOff: number } | null>(() => null),
  warn: vi.fn(),
  lotExp: vi.fn<(d: Uint8Array, a: number) => number>(() => 0),
  note: vi.fn(),
}));

vi.mock('../../src/parsers/markPrice.js', () => ({ readAssetEffectivePriceE6: mocks.effective }));
vi.mock('../../src/parsers/lotScale.js', async (orig) => ({
  ...(await orig<typeof import('../../src/parsers/lotScale.js')>()),
  lotExpOfSlabData: mocks.lotExp,
  noteLotExps: mocks.note,
}));
vi.mock('../../src/layout/resolve.js', () => ({
  hasWrapperMagic: mocks.magic,
  readAssetMarkEwmaE6: mocks.ewma,
  reportUnknownLayout: mocks.report,
}));
vi.mock('@percolatorct/sdk', async (orig) => ({
  ...(await orig<typeof import('@percolatorct/sdk')>()),
  detectSlabLayout: mocks.layout,
}));
vi.mock('../../src/db/insertTradeRow.js', () => ({ insertTradeRow: vi.fn(), insertTradeRows: vi.fn(), tradeKey: vi.fn() }));
vi.mock('../../src/db/marketRows.js', () => ({ getMarketRowsCached: vi.fn(async () => []) }));
vi.mock('../../src/db/tradeCursor.js', () => ({ loadTradeCursors: vi.fn(async () => new Map()), saveTradeCursor: vi.fn() }));
vi.mock('../../src/services/v22LogEvents.js', () => ({ recordV22LogEvents: vi.fn() }));
vi.mock('../../src/lib/skippedSignatures.js', () => ({ recordSkippedSignatures: vi.fn() }));
vi.mock('@percolatorct/shared', () => ({
  config: { allProgramIds: [] },
  createLogger: () => ({ info: vi.fn(), warn: mocks.warn, error: vi.fn(), debug: vi.fn() }),
  getConnection: vi.fn(),
  eventBus: { on: vi.fn(), off: vi.fn(), publish: vi.fn() },
  decodeBase58: vi.fn(),
  withRetry: vi.fn(async (fn: () => unknown) => fn()),
  captureException: vi.fn(),
}));

import { TradeIndexerPolling } from '../../src/services/TradeIndexer.js';

const SLAB = '11111111111111111111111111111111';
const read = (conn: unknown, asset = 0): Promise<number> =>
  (new TradeIndexerPolling() as unknown as { readMarkPriceFromSlab(c: unknown, s: string, a: number): Promise<number> })
    .readMarkPriceFromSlab(conn, SLAB, asset);
const conn = (info: unknown) => ({ getAccountInfo: vi.fn(async () => info) });
const buf = (n: number) => Buffer.alloc(n);

describe('readMarkPriceFromSlab sanity killers', () => {
  beforeEach(() => {
    vi.resetAllMocks();
    mocks.effective.mockReturnValue(null);
    mocks.magic.mockReturnValue(false);
    mocks.ewma.mockReturnValue(0n);
    mocks.layout.mockReturnValue(null);
    // Asset 3 has lot_exp 2 (one price unit = 100 tokens); every other asset is lot 0.
    mocks.lotExp.mockImplementation((_d, a) => (a === 3 ? 2 : 0));
  });

  it('K-T1: a missing account or one with no data returns 0 without reaching the parsers or the error log', async () => {
    expect(await read(conn(null))).toBe(0);
    expect(await read(conn({}))).toBe(0);
    expect(mocks.effective).not.toHaveBeenCalled();
    expect(mocks.warn).not.toHaveBeenCalled();
  });

  it('K-T26: the effective price is divided by 10^lot_exp of the fill asset once, and the lot cache is primed', async () => {
    mocks.effective.mockReturnValue(84_250_000);
    expect(await read(conn({ data: buf(64) }), 3)).toBeCloseTo(0.8425, 12);
    expect(mocks.lotExp.mock.calls.at(-1)?.[1]).toBe(3);
    expect(mocks.note).toHaveBeenCalledWith(SLAB, expect.any(Uint8Array));
  });

  it("K-T5 (#455): the v17 fallback reads the fill asset's own mark_ewma and divides it by 10^lot_exp once", async () => {
    mocks.magic.mockReturnValue(true);
    // Asset 0 holds a different mark: reading it instead of asset 3 would store the wrong asset's price.
    mocks.ewma.mockImplementation((_d, a) => (a === 3 ? 1_500_000n : a === 0 ? 41_600_000n : null));
    expect(await read(conn({ data: buf(64) }), 3)).toBeCloseTo(0.015, 12);
    expect(mocks.ewma).toHaveBeenCalledTimes(1);
    expect(mocks.ewma.mock.calls[0][1]).toBe(3);
    expect(mocks.lotExp.mock.calls.at(-1)?.[1]).toBe(3);
    expect(mocks.note).toHaveBeenCalledWith(SLAB, expect.any(Uint8Array));
  });

  it('K-T9 (#455): the largest in-range asset mark_ewma (1e12 - 1) passes (the 1e12 refusal itself is pinned in TradeIndexer.readMarkPrice.test.ts)', async () => {
    mocks.magic.mockReturnValue(true);
    mocks.ewma.mockImplementation((_d, a) => (a === 1 ? 999_999_999_999n : null));
    expect(await read(conn({ data: buf(64) }), 1)).toBe(999_999.999999);
    expect(mocks.ewma.mock.calls[0][1]).toBe(1);
  });

  it('K-T9b (#455): an asset index past the slots (no mark) gives 0, not another asset\'s mark', async () => {
    mocks.magic.mockReturnValue(true);
    mocks.ewma.mockImplementation((_d, a) => (a === 0 ? 2_000_000n : null));
    expect(await read(conn({ data: buf(64) }), 14)).toBe(0);
    expect(mocks.note).not.toHaveBeenCalled();
  });

  it('K-T18: the largest in-range v12 mark (1e12 - 1) passes', async () => {
    mocks.layout.mockReturnValue({ engineOff: 8, engineMarkPriceOff: 8 });
    const data = buf(32);
    data.writeBigUInt64LE(999_999_999_999n, 16);
    expect(await read(conn({ data }))).toBe(999_999.999999);
  });

  it('K-T11: a v17 market with an out-of-range mark_ewma never falls through to the v12 byte read', async () => {
    mocks.magic.mockReturnValue(true);
    mocks.ewma.mockReturnValue(1_000_000_000_000n);
    mocks.layout.mockReturnValue({ engineOff: 8, engineMarkPriceOff: 8 });
    const data = buf(32);
    data.writeBigUInt64LE(2_000_000n, 16);
    expect(await read(conn({ data }))).toBe(0);
    expect(mocks.layout).not.toHaveBeenCalled();
  });

  it('K-T13: a V0 layout (engineMarkPriceOff -1) yields 0 even when the slab is long enough', async () => {
    mocks.layout.mockReturnValue({ engineOff: 8, engineMarkPriceOff: -1 });
    const data = buf(32);
    data.writeBigUInt64LE(2_000_000n, 7);
    expect(await read(conn({ data }))).toBe(0);
  });

  it('K-T14: a short slab is refused by the length check, not by a caught RangeError', async () => {
    mocks.layout.mockReturnValue({ engineOff: 10, engineMarkPriceOff: 20 });
    expect(await read(conn({ data: buf(37) }))).toBe(0);
    expect(mocks.warn).not.toHaveBeenCalled();
  });

  it('K-T14b: a slab of exactly off + 8 bytes is long enough to read the v12 mark', async () => {
    mocks.layout.mockReturnValue({ engineOff: 10, engineMarkPriceOff: 20 });
    const data = buf(38);
    data.writeBigUInt64LE(3_000_000n, 30);
    expect(await read(conn({ data }))).toBe(3);
  });

  it('K-T25: an effective price of 0 is still the effective path (mark_ewma not consulted)', async () => {
    mocks.effective.mockReturnValue(0);
    expect(await read(conn({ data: buf(64) }))).toBe(0);
    expect(mocks.magic).not.toHaveBeenCalled();
    expect(mocks.ewma).not.toHaveBeenCalled();
  });

  it('K-T7: a zero mark_ewma is refused before scaling (lot cache not primed)', async () => {
    mocks.magic.mockReturnValue(true);
    mocks.ewma.mockReturnValue(0n);
    expect(await read(conn({ data: buf(64) }))).toBe(0);
    expect(mocks.note).not.toHaveBeenCalled();
  });
});
