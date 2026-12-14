// TS side of trades.asset_index (mutation run J-20261214, base 2f59d14). The migration widened the column to hold a u16,
// but every test that feeds the decoders and the writer uses asset 0..3, so a decoder that reads one byte, or reads
// the u16 as signed, and a writer that masks or clamps the value, all pass the related suite. Each of those files a
// fill under the wrong asset leg (or refuses it). These pin the full u16 range end to end through each producer.
import { IX_TAG } from "@percolatorct/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";

const h = vi.hoisted(() => ({ from: vi.fn(), insert: vi.fn(), upsert: vi.fn(), select: vi.fn() }));

vi.mock("@percolatorct/shared", async (orig) => ({
  ...(await orig<typeof import("@percolatorct/shared")>()),
  getSupabase: () => ({ from: h.from }),
  getNetwork: () => "devnet",
  createLogger: () => ({ warn: vi.fn(), error: vi.fn(), info: vi.fn(), debug: vi.fn() }),
}));

import { decodeRebalanceReduce, decodeV18BatchLegs, decodeV18SingleFill } from "../../src/parsers/percolatorTxParser.js";
import { decodeFillEventBytes, FILL_FIXED_LEN, FILL_REC_LEN, MOVE_LEN, NO_ASSET, REDUCE_LEN } from "../../src/parsers/v22FillEvents.js";
import { insertTradeRow, insertTradeRows, resetProvenanceColumnProbe, tradeKey, type IndexerTradeRow } from "../../src/db/insertTradeRow.js";
import { liquidationMarkers } from "../../src/services/v22LogEvents.js";
import type { V22EventRow } from "../../src/parsers/v22Events.js";
import { readAssetEffectivePriceE6 } from "../../src/parsers/markPrice.js";
import { readAssetMarkEwmaE6 } from "../../src/layout/resolve.js";
import { buildMarket, LAYOUT_V22 } from "../helpers/v22Fixtures.js";

/** u16 values that split a one-byte read (255/256/257), a signed read (32767/32768), and the ends (0, 65534, NO_ASSET). */
const U16S = [0, 1, 255, 256, 257, 4036, 32767, 32768, 40000, 65534, 65535];

const putU16 = (b: Uint8Array, o: number, v: number) => new DataView(b.buffer).setUint16(o, v, true);

describe("decoders return every u16 asset_index unchanged", () => {
  it.each([
    [IX_TAG.TradeNoCpi, 33, 43, 75],
    [IX_TAG.TradeCpi, 41, 51, 83],
  ])("single fill tag %i", (tag, assetOff, sizeOff, len) => {
    for (const v of U16S) {
      const d = new Uint8Array(len);
      d[0] = tag;
      putU16(d, assetOff, v);
      d[sizeOff] = 5;
      expect(decodeV18SingleFill(tag, d)?.assetIndex, `asset ${v}`).toBe(v);
    }
  });

  it.each([IX_TAG.BatchTradeNoCpi, IX_TAG.BatchTradeCpi])("batch legs tag %i keep each leg's own asset", (tag) => {
    const d = new Uint8Array(2 + 42 * U16S.length);
    d[0] = tag;
    d[1] = U16S.length;
    U16S.forEach((v, i) => {
      putU16(d, 2 + 42 * i, v);
      d[2 + 42 * i + 10] = 1;
    });
    expect(decodeV18BatchLegs(tag, d).map((l) => [l.legIndex, l.assetIndex])).toEqual(U16S.map((v, i) => [i, v]));
  });

  it("RebalanceReduce (tag 44)", () => {
    for (const v of U16S) {
      const d = new Uint8Array(35);
      d[0] = IX_TAG.RebalanceReduce;
      putU16(d, 17, v);
      d[19] = 9;
      expect(decodeRebalanceReduce(d)?.assetIndex, `asset ${v}`).toBe(v);
    }
  });

  it("v2.2 FILL event records", () => {
    const b = new Uint8Array(FILL_FIXED_LEN + FILL_REC_LEN * U16S.length);
    b[0] = 1;
    b[1] = 1;
    b[99] = U16S.length;
    U16S.forEach((v, i) => putU16(b, FILL_FIXED_LEN + FILL_REC_LEN * i, v));
    const r = decodeFillEventBytes(b);
    expect(r.ok && r.event.kind === "fill" ? r.event.recs.map((x) => x.assetIndex) : r).toEqual(U16S);
  });

  it("v2.2 REDUCE and MOVE events (MOVE maps only 0xFFFF to null)", () => {
    for (const v of U16S) {
      const red = new Uint8Array(REDUCE_LEN);
      red[0] = 2;
      red[1] = 1;
      red[109] = 3;
      putU16(red, 99, v);
      const r = decodeFillEventBytes(red);
      expect(r.ok && r.event.kind === "reduce" ? r.event.assetIndex : r, `reduce ${v}`).toBe(v);
      const mv = new Uint8Array(MOVE_LEN);
      mv[0] = 3;
      mv[1] = 1;
      mv[35] = 1;
      putU16(mv, 36, v);
      const m = decodeFillEventBytes(mv);
      expect(m.ok && m.event.kind === "move" ? m.event.assetIndex : m, `move ${v}`).toBe(v === NO_ASSET ? null : v);
    }
  });
});

const row = (asset_index: number, leg_index = 0): IndexerTradeRow => ({
  slab_address: "SlabAddress1111",
  trader: "Trader",
  side: "long",
  size: "10",
  price: 1.5,
  fee: 0.01,
  tx_signature: "sig-aaaaaaaaaaaaaaaa",
  asset_index,
  leg_index,
});

describe("the trades writer and its dedupe key carry the u16 unchanged", () => {
  beforeEach(() => {
    vi.resetAllMocks();
    resetProvenanceColumnProbe();
    h.insert.mockResolvedValue({ error: null });
    h.select.mockResolvedValue({ data: [], error: null });
    h.upsert.mockImplementation(() => ({ select: h.select }));
    h.from.mockImplementation(() => ({ insert: h.insert, upsert: h.upsert }));
  });

  it("insertTradeRow writes asset_index as given", async () => {
    for (const v of U16S) await insertTradeRow(row(v));
    expect(h.insert.mock.calls.map((c) => c[0].asset_index)).toEqual(U16S);
  });

  it("insertTradeRows upserts every leg's asset_index as given", async () => {
    await insertTradeRows(U16S.map((v, i) => row(v, i)));
    expect(h.upsert.mock.calls[0][0].map((r: { asset_index: number }) => r.asset_index)).toEqual(U16S);
  });

  it("tradeKey keeps assets apart that differ only above the low byte or the sign bit", () => {
    const keys = U16S.map((v) => tradeKey({ tx_signature: "s", asset_index: v, leg_index: 0 }));
    expect(new Set(keys).size).toBe(U16S.length);
    expect(tradeKey({ tx_signature: "s", asset_index: 40000, leg_index: 2 })).toBe("s|40000|2");
  });
});

describe("per-asset price readers refuse an asset_index outside the account's whole slots", () => {
  // slotCount is whole slots in the buffer, so asset == slotCount is a trailing partial slot. Stamp a sane value
  // where that partial slot's effective_price / oracle-profile mark_ewma would sit: a `>` bound would read it.
  const SLOTS = 2;
  const PRICE = 123_000_000n;
  const effOff = (i: number) => LAYOUT_V22.marketGroupOff + LAYOUT_V22.marketGroupLen + i * LAYOUT_V22.assetSlotStride + LAYOUT_V22.wrapperSlotLen + LAYOUT_V22.assetState.effectivePrice;
  const ewmaOff = (i: number) => LAYOUT_V22.marketGroupOff + LAYOUT_V22.marketGroupLen + i * LAYOUT_V22.assetSlotStride + LAYOUT_V22.wrapperSlot.oracleProfile + 168;
  const withPartialSlot = (): Uint8Array => {
    const whole = buildMarket(LAYOUT_V22, { slots: SLOTS });
    const d = new Uint8Array(whole.length + LAYOUT_V22.assetSlotStride - 1); // one byte short of a third slot
    d.set(whole);
    const dv = new DataView(d.buffer);
    for (let i = 0; i <= SLOTS; i++) {
      dv.setBigUint64(effOff(i), PRICE + BigInt(i), true);
      dv.setBigUint64(ewmaOff(i), PRICE + BigInt(i), true);
    }
    return d;
  };

  it("effective_price: whole slots read, asset == slotCount is null", () => {
    const d = withPartialSlot();
    expect(effOff(SLOTS) + 8).toBeLessThanOrEqual(d.length); // the partial slot's bytes are really there
    expect(readAssetEffectivePriceE6(d, SLOTS - 1)).toBe(Number(PRICE) + SLOTS - 1);
    expect(readAssetEffectivePriceE6(d, SLOTS)).toBeNull();
    expect(readAssetEffectivePriceE6(d, -1)).toBeNull();
  });

  it("oracle-profile mark_ewma: whole slots read, asset == slotCount and -1 are null", () => {
    const d = withPartialSlot();
    expect(readAssetMarkEwmaE6(d, SLOTS - 1, "killer")).toBe(PRICE + BigInt(SLOTS - 1));
    expect(readAssetMarkEwmaE6(d, SLOTS, "killer")).toBeNull();
    expect(readAssetMarkEwmaE6(d, -1, "killer")).toBeNull();
  });
});

describe("v2.2 liquidation markers keep the event's asset_index", () => {
  it("marker asset_index equals the REDUCE event's, for every u16", () => {
    const rows: V22EventRow[] = U16S.map((v) => ({
      signature: "sigL",
      ix_index: 0,
      inner_index: -1,
      kind: "reduce_event",
      slab_address: "SlabAddress1111",
      asset_index: v,
      actor: "Portfolio1111",
      subject: null,
      amount: null,
      detail: { reason: 3, gen_current: true },
      slot: 1,
      block_time: null,
    }));
    expect(liquidationMarkers(rows).map((m) => m.asset_index)).toEqual(U16S);
  });
});
