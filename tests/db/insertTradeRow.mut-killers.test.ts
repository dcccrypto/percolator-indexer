/**
 * Mutation killers for src/db/insertTradeRow.ts (J-20261214 hand-mutation run on 7fd55fd).
 *
 * Each test fails on one surviving mutant and passes on base:
 *   M11 explicit `price_lot_exp: null` fell through to per-token 0 (claims a scale nobody knows)
 *   M12 `k <= 15` -> `k < 15` (a valid exponent 15 stored as unknown)
 *   M13 `k >= 0` -> `k > 0` (an explicit per-token 0 stored as unknown)
 *   M28 price_lot_exp column never re-probed (every later row NULL until restart)
 *   M33 asset_index not written (DB default 0: legs on two assets collapse into one row)
 *   M34 leg_index written as 0 (two legs of one tx collapse into one row)
 * M33/M34 are otherwise only killed by trade-dedup-195.realpg, which skips without Postgres binaries.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const db = vi.hoisted(() => ({ from: vi.fn(), insert: vi.fn(), upsert: vi.fn(), select: vi.fn() }));
vi.mock("@percolatorct/shared", () => ({
  getSupabase: () => ({ from: db.from }),
  getNetwork: () => "devnet",
  createLogger: () => ({ warn: vi.fn(), info: vi.fn(), error: vi.fn(), debug: vi.fn() }),
}));

import {
  insertTradeRow,
  insertTradeRows,
  priceLotExpOf,
  resetProvenanceColumnProbe,
  type IndexerTradeRow,
} from "../../src/db/insertTradeRow.js";

const row = (o: Partial<IndexerTradeRow> = {}): IndexerTradeRow => ({
  slab_address: "slab", trader: "t", side: "long", size: "1", price: 0.063, fee: 0,
  tx_signature: "sig", asset_index: 0, leg_index: 0, size_provenance: "matcher_exact", ...o,
});
const MISSING_LOT = { code: "PGRST204", message: "Could not find the 'price_lot_exp' column of 'trades' in the schema cache" };

beforeEach(() => {
  vi.resetAllMocks();
  resetProvenanceColumnProbe();
  db.insert.mockResolvedValue({ error: null });
  db.select.mockResolvedValue({ data: [], error: null });
  db.upsert.mockImplementation(() => ({ select: db.select }));
  db.from.mockImplementation(() => ({ insert: db.insert, upsert: db.upsert }));
});
afterEach(() => vi.useRealTimers());

describe("priceLotExpOf boundaries (wrong or lost price exponent)", () => {
  it("M11: an explicit null on a priced row stays NULL (unknown), never defaults to per-token 0", async () => {
    expect(priceLotExpOf({ price: 1.25, price_lot_exp: null })).toBeNull();
    await insertTradeRows([row({ price_lot_exp: null })]);
    expect(db.upsert.mock.calls[0][0][0]).toHaveProperty("price_lot_exp", null);
  });

  it("M12/M13: the range ends 0 and 15 are kept as given", async () => {
    expect(priceLotExpOf({ price: 1, price_lot_exp: 0 })).toBe(0);
    expect(priceLotExpOf({ price: 1, price_lot_exp: 15 })).toBe(15);
    await insertTradeRows([row({ price_lot_exp: 0 }), row({ leg_index: 1, price_lot_exp: 15 })]);
    expect((db.upsert.mock.calls[0][0] as Array<Record<string, unknown>>).map((r) => r.price_lot_exp)).toEqual([0, 15]);
  });
});

describe("price_lot_exp column fallback recovers", () => {
  it("M28: after the reprobe window the column is sent again (migration applied without a restart)", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-12-14T00:00:00Z"));
    db.insert.mockResolvedValueOnce({ error: MISSING_LOT }).mockResolvedValue({ error: null });
    await insertTradeRow(row());
    await insertTradeRow(row({ leg_index: 1 }));
    expect(db.insert.mock.calls[2][0]).not.toHaveProperty("price_lot_exp");
    vi.advanceTimersByTime(10 * 60_000);
    await insertTradeRow(row({ leg_index: 2 }));
    expect(db.insert.mock.calls[3][0]).toHaveProperty("price_lot_exp", 0);
  });
});

describe("each leg keeps its own dedupe key in the written row", () => {
  it("M33/M34: legs on different assets and leg positions of one tx are sent with their own asset_index and leg_index", async () => {
    await insertTradeRows([
      row({ tx_signature: "batch", asset_index: 0, leg_index: 0 }),
      row({ tx_signature: "batch", asset_index: 3, leg_index: 0 }),
      row({ tx_signature: "batch", asset_index: 3, leg_index: 1 }),
    ]);
    const sent = db.upsert.mock.calls[0][0] as Array<Record<string, unknown>>;
    expect(sent.map((r) => [r.tx_signature, r.asset_index, r.leg_index])).toEqual([
      ["batch", 0, 0],
      ["batch", 3, 0],
      ["batch", 3, 1],
    ]);
  });

  it("M33/M34: the single-row path writes asset_index and leg_index too", async () => {
    await insertTradeRow(row({ asset_index: 7, leg_index: 2 }));
    expect(db.insert.mock.calls[0][0]).toMatchObject({ asset_index: 7, leg_index: 2 });
  });
});
