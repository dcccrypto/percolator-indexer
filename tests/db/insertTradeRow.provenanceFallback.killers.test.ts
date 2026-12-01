// When trades.size_provenance (or price_lot_exp) is missing, insertTradeRow/insertTradeRows retry without
// the column. That fallback write is the normal path for every trade in an environment without the
// migration, and the batch path uses ignoreDuplicates, so a wrong price or size stored here can never be
// repaired by re-indexing. These tests pin the fallback payload to the original payload minus the one
// missing column, plus the retry count, the re-probe boundary and the error classification around it.
// Mocked Supabase only.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const db = vi.hoisted(() => ({ from: vi.fn(), insert: vi.fn(), upsert: vi.fn(), select: vi.fn() }));

vi.mock("@percolatorct/shared", () => ({
  getSupabase: () => ({ from: db.from }),
  getNetwork: () => "devnet",
  createLogger: () => ({ warn: vi.fn(), info: vi.fn(), error: vi.fn(), debug: vi.fn() }),
}));

import { insertTradeRow, insertTradeRows, resetProvenanceColumnProbe } from "../../src/db/insertTradeRow.js";
import type { IndexerTradeRow } from "../../src/db/insertTradeRow.js";

// price and size are deliberately different values so a swapped or nulled field shows up.
const row = (o: Partial<IndexerTradeRow> = {}): IndexerTradeRow => ({
  slab_address: "slab", trader: "t", side: "long", size: "483", price: 13.861751, fee: 0.01,
  tx_signature: "sig", asset_index: 0, leg_index: 0, size_provenance: "matcher_exact", ...o,
});
const MISSING_PROV = { code: "PGRST204", message: "Could not find the 'size_provenance' column of 'trades' in the schema cache" };
const MISSING_PLE = { code: "PGRST204", message: "Could not find the 'price_lot_exp' column of 'trades' in the schema cache" };
const withoutProv = (r: Record<string, unknown>) => {
  const { size_provenance: _p, ...rest } = r;
  return rest;
};

describe("insertTradeRow size_provenance fallback payload", () => {
  beforeEach(() => {
    vi.resetAllMocks();
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-11-16T00:00:00Z"));
    resetProvenanceColumnProbe();
    db.upsert.mockImplementation(() => ({ select: db.select }));
    db.from.mockImplementation(() => ({ insert: db.insert, upsert: db.upsert }));
    db.select.mockResolvedValue({ data: [], error: null });
  });
  afterEach(() => vi.useRealTimers());

  it("single: the fallback write equals the first payload minus size_provenance (price, size, price_lot_exp kept)", async () => {
    db.insert.mockResolvedValueOnce({ error: MISSING_PROV }).mockResolvedValue({ error: null });
    await expect(insertTradeRow(row({ price_lot_exp: 2 }))).resolves.toBe(true);
    expect(db.insert).toHaveBeenCalledTimes(2);
    const [first, fallback] = db.insert.mock.calls.map((c) => c[0]);
    expect(first).toHaveProperty("size_provenance", "matcher_exact");
    expect(fallback).toEqual(withoutProv(first));
    expect(fallback).toMatchObject({ price: 13.861751, size: "483", price_lot_exp: 2 });
  });

  it("single: later writes while the column is still missing keep exact price and size", async () => {
    db.insert.mockResolvedValueOnce({ error: MISSING_PROV }).mockResolvedValue({ error: null });
    await insertTradeRow(row());
    await insertTradeRow(row({ leg_index: 1, size: "7", price: 0.5 }));
    const steady = db.insert.mock.calls[2][0];
    expect(steady).not.toHaveProperty("size_provenance");
    expect(steady).toMatchObject({ price: 0.5, size: "7", leg_index: 1, price_lot_exp: 0 });
  });

  it("batch: the fallback upsert equals the first payload minus size_provenance, per row", async () => {
    db.select.mockResolvedValueOnce({ data: null, error: MISSING_PROV }).mockResolvedValue({ data: [], error: null });
    await insertTradeRows([row({ price_lot_exp: 2 }), row({ leg_index: 1, size: "7", price: 0.5 })]);
    expect(db.upsert).toHaveBeenCalledTimes(2);
    const [first, fallback] = db.upsert.mock.calls.map((c) => c[0] as Record<string, unknown>[]);
    expect(first[0]).toHaveProperty("size_provenance", "matcher_exact");
    expect(fallback).toEqual(first.map(withoutProv));
    expect(fallback[0]).toMatchObject({ price: 13.861751, size: "483", price_lot_exp: 2 });
    expect(fallback[1]).toMatchObject({ price: 0.5, size: "7", price_lot_exp: 0 });
  });

  it("batch: the fallback upsert keeps ignoreDuplicates on the dedupe key", async () => {
    db.select.mockResolvedValueOnce({ data: null, error: MISSING_PROV }).mockResolvedValue({ data: [], error: null });
    await insertTradeRows([row()]);
    expect(db.upsert.mock.calls[1][1]).toEqual({ onConflict: "tx_signature,asset_index,leg_index", ignoreDuplicates: true });
  });
});

describe("insertTradeRow missing-column retries and classification", () => {
  beforeEach(() => {
    vi.resetAllMocks();
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-11-16T00:00:00Z"));
    resetProvenanceColumnProbe();
    db.upsert.mockImplementation(() => ({ select: db.select }));
    db.from.mockImplementation(() => ({ insert: db.insert, upsert: db.upsert }));
    db.select.mockResolvedValue({ data: [], error: null });
  });
  afterEach(() => vi.useRealTimers());

  it("single: both optional columns missing -> 3 attempts and the row is written", async () => {
    db.insert.mockResolvedValueOnce({ error: MISSING_PROV }).mockResolvedValueOnce({ error: MISSING_PLE }).mockResolvedValue({ error: null });
    await expect(insertTradeRow(row())).resolves.toBe(true);
    expect(db.insert).toHaveBeenCalledTimes(3);
    const last = db.insert.mock.calls[2][0];
    expect(last).not.toHaveProperty("size_provenance");
    expect(last).not.toHaveProperty("price_lot_exp");
    expect(last).toMatchObject({ price: 13.861751, size: "483" });
  });

  it("batch: both optional columns missing -> 3 attempts and the rows are written", async () => {
    db.select
      .mockResolvedValueOnce({ data: null, error: MISSING_PROV })
      .mockResolvedValueOnce({ data: null, error: MISSING_PLE })
      .mockResolvedValue({ data: [{ tx_signature: "sig", asset_index: 0, leg_index: 0 }], error: null });
    await expect(insertTradeRows([row()])).resolves.toEqual([{ tx_signature: "sig", asset_index: 0, leg_index: 0 }]);
    expect(db.upsert).toHaveBeenCalledTimes(3);
  });

  it("a PGRST204 about price_lot_exp keeps size_provenance and drops only price_lot_exp", async () => {
    db.insert.mockResolvedValueOnce({ error: MISSING_PLE }).mockResolvedValue({ error: null });
    await expect(insertTradeRow(row())).resolves.toBe(true);
    const [first, fallback] = db.insert.mock.calls.map((c) => c[0]);
    const { price_lot_exp: _k, ...firstWithoutPle } = first;
    expect(fallback).toEqual(firstWithoutPle);
    expect(fallback).toHaveProperty("size_provenance", "matcher_exact");
  });

  it("a non-PGRST204 error naming size_provenance (CHECK violation) throws and does not drop the column", async () => {
    db.insert
      .mockResolvedValueOnce({ error: { code: "23514", message: 'new row for relation "trades" violates check constraint "trades_size_provenance_check"' } })
      .mockResolvedValue({ error: null });
    await expect(insertTradeRow(row())).rejects.toThrow("size_provenance_check");
    expect(db.insert).toHaveBeenCalledTimes(1);
    await insertTradeRow(row({ leg_index: 1 }));
    expect(db.insert.mock.calls[1][0]).toHaveProperty("size_provenance", "matcher_exact");
  });

  it("the column is re-sent at exactly the 5 min re-probe boundary", async () => {
    db.insert.mockResolvedValueOnce({ error: MISSING_PROV }).mockResolvedValue({ error: null });
    await insertTradeRow(row());
    vi.advanceTimersByTime(5 * 60_000 - 1);
    await insertTradeRow(row({ leg_index: 1 }));
    expect(db.insert.mock.calls[2][0]).not.toHaveProperty("size_provenance");
    vi.advanceTimersByTime(1);
    await insertTradeRow(row({ leg_index: 2 }));
    expect(db.insert.mock.calls[3][0]).toHaveProperty("size_provenance", "matcher_exact");
  });
});
