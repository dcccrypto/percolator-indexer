// Killers for cpiFillAlreadyStored's market scope (src/db/storedLegs.ts:196). The base tests only
// vary trader/side/liquidation/tag-44 for TradeCpi legs, so dropping the asset_index or
// slab_address filter survived: a stored fill on ANOTHER asset (or slab) with the same trader and
// side then counts as "this leg is already stored", and the real fill is never inserted (missing
// from positions and PnL).
import { describe, it, expect, vi } from "vitest";

// storedLegs.ts reads getSupabase/createLogger at call/import time; the pure matchers need neither.
vi.mock("@percolatorct/shared", () => ({
  createLogger: () => ({ warn: vi.fn(), error: vi.fn(), info: vi.fn(), debug: vi.fn() }),
  getSupabase: () => {
    throw new Error("no DB in this test");
  },
}));

import { cpiFillAlreadyStored, type StoredLeg } from "../../src/db/storedLegs.js";

const leg = (o: Partial<StoredLeg> = {}): StoredLeg => ({
  slab_address: "S", asset_index: 0, leg_index: 0, trader: "T", side: "long", size: "100", is_liquidation: false, ...o,
});
const f = { slab: "S", assetIndex: 0, legIndex: 5, trader: "T", side: "long" as const, ordinal: 1 };

describe("cpiFillAlreadyStored market scope", () => {
  it("does not count a same trader/side fill on another asset of the slab", () => {
    expect(cpiFillAlreadyStored([leg({ asset_index: 1 })], f)).toBe(false);
  });

  it("does not take a row at the same leg_index on another asset as this leg", () => {
    expect(cpiFillAlreadyStored([leg({ asset_index: 1, leg_index: 5 })], f)).toBe(false);
  });

  it("does not count a same trader/side fill on another slab", () => {
    expect(cpiFillAlreadyStored([leg({ slab_address: "X" })], f)).toBe(false);
    expect(cpiFillAlreadyStored([leg({ slab_address: "X", leg_index: 5 })], f)).toBe(false);
  });

  it("counts only same-asset rows towards the ordinal (split order across assets)", () => {
    const stored = [leg({ leg_index: 0 }), leg({ asset_index: 1, leg_index: 1 })];
    expect(cpiFillAlreadyStored(stored, { ...f, ordinal: 1 })).toBe(true);
    expect(cpiFillAlreadyStored(stored, { ...f, ordinal: 2 })).toBe(false);
  });
});
