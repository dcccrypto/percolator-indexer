import { beforeAll, beforeEach, describe, expect, it } from "vitest";
import { ASSET_STATE_MARKET_ID_OFF, MAX_MARKET_NOTES, assetGenerationOf, marketNotesEvicted, marketVersionOf, noteMarketLayout, resetMarketLayoutNotes } from "../../src/layout/marketVersions.js";
import { registrationSliceLen } from "../../src/layout/resolve.js";
import { LAYOUT_V21, LAYOUT_V22, REAL_MARKET_V21, buildMarket, stampHeader } from "../helpers/v22Fixtures.js";

beforeEach(() => resetMarketLayoutNotes());

/** One read-only v2.2 1-slot market, built once for the file: noteMarketLayout never mutates its input, and the cap loops reuse it. */
let V22_ONE: Uint8Array;
beforeAll(() => {
  V22_ONE = buildMarket(LAYOUT_V22, { slots: 1 });
});

/** Fill the note map to MAX_MARKET_NOTES distinct slabs `${prefix}${first..MAX-1}` (the only way in: the cap is a module constant, there is no seam). */
function fillTo(prefix: string, first: number, count: number, d: Uint8Array): void {
  for (let i = first; i < count; i++) noteMarketLayout(`${prefix}${i}`, d);
}

/** Stamp asset `i`'s generation (`market_id`, u64 at the start of its engine slot). */
function withGeneration(d: Uint8Array, layout: typeof LAYOUT_V22, i: number, gen: bigint): Uint8Array {
  const off = layout.marketGroupOff + layout.marketGroupLen + i * layout.assetSlotStride + layout.wrapperSlotLen + ASSET_STATE_MARKET_ID_OFF;
  new DataView(d.buffer, d.byteOffset).setBigUint64(off, gen, true);
  return d;
}

describe("noteMarketLayout / marketVersionOf / assetGenerationOf", () => {
  it("the generation sits at the engine slot start: asset 0 of a v2.2 market is at 2,406 (layout-v22.json: asset0_asset_state_field_abs.market_id)", () => {
    expect(LAYOUT_V22.marketGroupOff + LAYOUT_V22.marketGroupLen + LAYOUT_V22.wrapperSlotLen).toBe(2_406);
    const d = withGeneration(buildMarket(LAYOUT_V22, { slots: 2 }), LAYOUT_V22, 0, 7n);
    withGeneration(d, LAYOUT_V22, 1, 9n);
    noteMarketLayout("S", d);
    expect(marketVersionOf("S")).toBe(19);
    expect([assetGenerationOf("S", 0), assetGenerationOf("S", 1), assetGenerationOf("S", 2)]).toEqual([7n, 9n, null]);
    expect(new DataView(d.buffer).getBigUint64(2_406, true)).toBe(7n); // the independent byte check
  });

  it("v2.1: VERSION 18 recorded from a REAL devnet capture; its generations come from ITS slot geometry", () => {
    noteMarketLayout("R", REAL_MARKET_V21);
    expect(marketVersionOf("R")).toBe(LAYOUT_V21.version);
    expect(assetGenerationOf("R", 0)).not.toBeNull();
  });

  it("a light (sliced) read records the VERSION but keeps the generations an earlier full read recorded", () => {
    const d = withGeneration(buildMarket(LAYOUT_V22, { slots: 1 }), LAYOUT_V22, 0, 5n);
    noteMarketLayout("S", d);
    noteMarketLayout("S", d.subarray(0, registrationSliceLen()));
    expect(marketVersionOf("S")).toBe(19);
    expect(assetGenerationOf("S", 0)).toBe(5n);
    // a full read replaces them
    noteMarketLayout("S", withGeneration(buildMarket(LAYOUT_V22, { slots: 1 }), LAYOUT_V22, 0, 6n));
    expect(assetGenerationOf("S", 0)).toBe(6n);
  });

  it("not a market (wrong magic / kind / unknown VERSION / short): nothing recorded, never throws", () => {
    noteMarketLayout("A", new Uint8Array(10));
    noteMarketLayout("B", stampHeader(new Uint8Array(4200), 2, 19));
    noteMarketLayout("C", buildMarket(LAYOUT_V22, {}, 20));
    noteMarketLayout("D", new TextEncoder().encode("PERCOLAT........ legacy v1 slab ........"));
    for (const s of ["A", "B", "C", "D"]) expect(marketVersionOf(s)).toBeNull();
  });
});

describe("noteMarketLayout edge branches", () => {
  const slotOff = (i: number) => LAYOUT_V22.marketGroupOff + LAYOUT_V22.marketGroupLen + i * LAYOUT_V22.assetSlotStride + LAYOUT_V22.wrapperSlotLen + ASSET_STATE_MARKET_ID_OFF;

  it("a buffer cut inside a later slot records only the slots the geometry counts as whole", () => {
    const d = withGeneration(buildMarket(LAYOUT_V22, { slots: 2 }), LAYOUT_V22, 0, 3n);
    withGeneration(d, LAYOUT_V22, 1, 4n);
    noteMarketLayout("T", d.subarray(0, slotOff(1) + 4)); // 4 of slot 1's 8 bytes
    expect(marketVersionOf("T")).toBe(19);
    expect(assetGenerationOf("T", 0)).toBe(3n);
    expect(assetGenerationOf("T", 1)).toBeNull();
  });

  it("a light read of a slab never read before records the VERSION with no generations", () => {
    const d = buildMarket(LAYOUT_V22, { slots: 1 });
    noteMarketLayout("L", d.subarray(0, registrationSliceLen()));
    expect(marketVersionOf("L")).toBe(19);
    expect(assetGenerationOf("L", 0)).toBeNull();
  });

  it("an unknown slab reads as null for VERSION and generation", () => {
    expect(marketVersionOf("never")).toBeNull();
    expect(assetGenerationOf("never", 0)).toBeNull();
    expect(assetGenerationOf("never", -1)).toBeNull();
  });

  it("each mapped VERSION (18 -> v2.1, 19 -> v2.2) is recorded; 0, 17 and 20 (out of range) are not", () => {
    noteMarketLayout("v18", REAL_MARKET_V21);
    noteMarketLayout("v19", buildMarket(LAYOUT_V22, { slots: 1 }));
    expect([marketVersionOf("v18"), marketVersionOf("v19")]).toEqual([18, 19]);
    for (const v of [0, 1, 17, 20, 255]) {
      noteMarketLayout(`bad${v}`, buildMarket(LAYOUT_V22, {}, v));
      expect(marketVersionOf(`bad${v}`)).toBeNull();
    }
  });
});


describe("IDX-BUG-MARKETVERSIONSCAP leads", () => {
  const slotOff = (i: number) => LAYOUT_V22.marketGroupOff + LAYOUT_V22.marketGroupLen + i * LAYOUT_V22.assetSlotStride + LAYOUT_V22.wrapperSlotLen + ASSET_STATE_MARKET_ID_OFF;

  it("lead 2: a partial read holding fewer slots keeps the generations of the higher slots from an earlier full read", () => {
    const d = withGeneration(buildMarket(LAYOUT_V22, { slots: 3 }), LAYOUT_V22, 0, 3n);
    withGeneration(d, LAYOUT_V22, 1, 4n);
    withGeneration(d, LAYOUT_V22, 2, 5n);
    noteMarketLayout("P", d);
    const partial = withGeneration(buildMarket(LAYOUT_V22, { slots: 3 }), LAYOUT_V22, 0, 8n);
    noteMarketLayout("P", partial.subarray(0, slotOff(1) - 4)); // slot 0 whole only
    expect(assetGenerationOf("P", 0)).toBe(8n);
    expect(assetGenerationOf("P", 1)).toBe(4n);
    expect(assetGenerationOf("P", 2)).toBe(5n);
  });

  it("lead 3: a light read carrying a different VERSION does not keep generations of the old layout", () => {
    noteMarketLayout("V", REAL_MARKET_V21);
    expect(assetGenerationOf("V", 0)).not.toBeNull();
    const d = buildMarket(LAYOUT_V22, { slots: 1 });
    noteMarketLayout("V", d.subarray(0, registrationSliceLen()));
    expect(marketVersionOf("V")).toBe(19);
    expect(assetGenerationOf("V", 0)).toBeNull();
  });
});

describe("cap value, partial trailing slot and LRU refresh on a VERSION change", () => {
  const slotOff = (i: number) => LAYOUT_V22.marketGroupOff + LAYOUT_V22.marketGroupLen + i * LAYOUT_V22.assetSlotStride + LAYOUT_V22.wrapperSlotLen + ASSET_STATE_MARKET_ID_OFF;

  it("the cap is 20,000; the 20,001st NEW slab evicts exactly the oldest; a re-note (same or new VERSION) is refreshed in place, kept as most recent, and survives the next eviction (two evictions in all)", () => {
    // The cap is a module constant, so the VALUE is pinned here once and the single fill to it is shared by every cap claim below.
    expect(MAX_MARKET_NOTES).toBe(20_000);
    noteMarketLayout("v21-first", REAL_MARKET_V21);
    fillTo("m", 1, MAX_MARKET_NOTES, V22_ONE);
    expect(marketNotesEvicted()).toBe(0);
    expect(marketVersionOf("v21-first")).toBe(LAYOUT_V21.version);
    // at the cap an already-noted slab is refreshed in place: no eviction, and it moves to most recent
    noteMarketLayout("v21-first", withGeneration(buildMarket(LAYOUT_V22, { slots: 1 }), LAYOUT_V22, 0, 9n)); // VERSION 18 -> 19
    noteMarketLayout("m1", V22_ONE); // same VERSION
    expect(marketNotesEvicted()).toBe(0);
    // eviction 1: a NEW slab at the cap is still noted, the least-recently-noted (m2, as v21-first and m1 were refreshed) goes
    noteMarketLayout("one-more", V22_ONE);
    expect(marketNotesEvicted()).toBe(1);
    expect(marketVersionOf("one-more")).toBe(19);
    expect(marketVersionOf("m2")).toBeNull();
    expect(marketVersionOf("m3")).toBe(19);
    expect(marketVersionOf("v21-first")).toBe(19);
    expect(assetGenerationOf("v21-first", 0)).toBe(9n);
    expect(marketVersionOf("m1")).toBe(19);
    // eviction 2: next oldest is m3, the refreshed ones still survive
    noteMarketLayout("and-another", V22_ONE);
    expect(marketNotesEvicted()).toBe(2);
    expect(marketVersionOf("m3")).toBeNull();
    expect(marketVersionOf("m4")).toBe(19);
    expect(marketVersionOf("v21-first")).toBe(19);
    expect(marketVersionOf("m1")).toBe(19);
  });

  it("a buffer cut just after slot 1's market_id (rest of slot 1 missing) records slot 0 only", () => {
    // The earlier cut-inside-market_id test is also caught by the bounds guard; this cut is caught only by slotCount.
    const d = withGeneration(buildMarket(LAYOUT_V22, { slots: 2 }), LAYOUT_V22, 0, 3n);
    withGeneration(d, LAYOUT_V22, 1, 4n);
    noteMarketLayout("T", d.subarray(0, slotOff(1) + 8));
    expect(assetGenerationOf("T", 0)).toBe(3n);
    expect(assetGenerationOf("T", 1)).toBeNull();
  });

  it("below the cap, a VERSION change still moves the slab to most recent", () => {
    const v22 = V22_ONE;
    noteMarketLayout("mig", REAL_MARKET_V21);
    fillTo("c", 1, MAX_MARKET_NOTES - 1, v22); // size MAX - 1
    noteMarketLayout("mig", v22); // VERSION 18 -> 19, not at the cap
    noteMarketLayout("x", v22); // size MAX
    noteMarketLayout("overflow", v22);
    expect(marketVersionOf("mig")).toBe(19);
    expect(marketVersionOf("c1")).toBeNull();
  });

  it("71 markets (the devnet v2.2 count at slot 525,623,852) noted over 50 sweeps never evict", () => {
    const v22 = V22_ONE;
    for (let pass = 0; pass < 50; pass++) for (let i = 0; i < 71; i++) noteMarketLayout(`live${i}`, v22);
    expect(marketNotesEvicted()).toBe(0);
  });

  it("past the cap, a market noted first in a pass is evicted by the rest of the pass and comes back on the next note", () => {
    const v22 = V22_ONE;
    noteMarketLayout("live", withGeneration(buildMarket(LAYOUT_V22, { slots: 1 }), LAYOUT_V22, 0, 5n));
    fillTo("junk", 0, MAX_MARKET_NOTES, v22);
    expect(marketVersionOf("live")).toBeNull();
    expect(assetGenerationOf("live", 0)).toBeNull();
    noteMarketLayout("live", withGeneration(buildMarket(LAYOUT_V22, { slots: 1 }), LAYOUT_V22, 0, 5n));
    expect(marketVersionOf("live")).toBe(19);
    expect(assetGenerationOf("live", 0)).toBe(5n);
    expect(marketNotesEvicted()).toBe(2);
  });
});
