/**
 * readAssetEffectivePriceE6 on REAL devnet v2.2 (VERSION 19) slabs, offline.
 *
 * Fixture: tests/fixtures/v22-markprice-effective-devnet-20261212.fixture.json, captured read-only on 2026-12-12:
 *   - 2298qSZP… 4059 B, 1 slot (live wrapper 5NGgnU2j, the older engine geometry)
 *   - 2xM857tp… 4107 B, 1 slot (live wrapper 5NGgnU2j, the newer engine geometry)
 *   - 2xhsLP9N… 14703 B, 5 slots (wrapper 6kpg2wi7), so asset >= 1 goes through the real slot stride
 * In the full scan of both wrappers (105 markets, 117 asset slots), the indexer, the prog-struct offset and SDK
 * 17875fb (readAssetPricesP3 and decodeAssetBandStateV22) agreed on every asset. This file pins three of those
 * markets.
 *
 * The expected values are independent of the SDK table: each one is the raw u64 at an offset computed from the
 * Rust structs. percolator-prog feat/v22-rc23-2026-10-22 @ 7e9c1b65 src/v16_program.rs: HEADER_LEN = 16 (:158),
 * WRAPPER_CONFIG_LEN = 576 (:159), ASSET_ORACLE_WRAPPER_LEN = 1024 (:390), dynamic_slot_offset (:5556),
 * asset_slot_range = dynamic_slot_offset + ASSET_ORACLE_WRAPPER_LEN (:5565), reader slot.asset.effective_price
 * (:6994). In engine src/v16.rs, effective_price sits at +25 in AssetStateV16Account (market_id 8 + retired_slot 8
 * + lifecycle 1 + raw_oracle_target_price 8). All fields are align-1 V16Pod* types, so the offset is the plain sum.
 * The struct is at e2169177 :8855 (field :8860) and at the prog's pinned engine 5914f27a :10624 (field :10629).
 * MarketGroupV16HeaderAccount is 806 B at e2169177 (:9479) and 790 B at 5914f27a (:11334). The slot stride is
 * ASSET_ORACLE_WRAPPER_LEN + size_of(EngineAssetSlotV16Account): 1024 + 1637 = 2661 at e2169177 and
 * 1024 + 1701 = 2725 at 5914f27a.
 */
import { readFileSync } from "node:fs";
import { describe, it, expect } from "vitest";
import { readAssetEffectivePriceE6 } from "../../src/parsers/markPrice.js";

type Mkt = { program: string; slot: number; slab: string; len: number; engine: string; groupLen: number; stride: number; effectiveE6: string[]; data: string };
const fx = JSON.parse(readFileSync(new URL("../fixtures/v22-markprice-effective-devnet-20261212.fixture.json", import.meta.url), "utf8")) as { markets: Mkt[] };

const MARKET_GROUP_OFF = 16 + 576; // HEADER_LEN + WRAPPER_CONFIG_LEN
const WRAPPER_SLOT = 1024; // ASSET_ORACLE_WRAPPER_LEN
const EFFECTIVE_IN_ASSET = 25;
// [MarketGroupV16HeaderAccount size, ASSET_ORACLE_WRAPPER_LEN + size_of(EngineAssetSlotV16Account)] per engine, from the header.
const ENGINE_GEOMETRY: Record<string, [number, number]> = { e2169177: [806, 2661], "5914f27a": [790, 2725] };
const progEffOff = (m: Mkt, i: number) => MARKET_GROUP_OFF + m.groupLen + i * m.stride + WRAPPER_SLOT + EFFECTIVE_IN_ASSET;
const bytes = (m: Mkt) => new Uint8Array(Buffer.from(m.data, "base64"));
const u64 = (d: Uint8Array, o: number) => new DataView(d.buffer, d.byteOffset, d.byteLength).getBigUint64(o, true);

describe("readAssetEffectivePriceE6 on real devnet v2.2 slabs", () => {
  it("the fixture is what it claims: three VERSION 19 markets over both engine geometries (1-slot and 5-slot), with whole slot counts", () => {
    expect(fx.markets.map((m) => m.len)).toEqual([4059, 4107, 14703]);
    for (const m of fx.markets) {
      const d = bytes(m);
      expect(d.length).toBe(m.len);
      expect([m.groupLen, m.stride]).toEqual(ENGINE_GEOMETRY[m.engine]); // fixture geometry is tied to the cited structs
      expect(u64(d, 0)).toBe(0x5045524356313600n); // magic
      expect(d[8] | (d[9] << 8)).toBe(19); // VERSION
      expect(d[10]).toBe(1); // KIND_MARKET
      expect((m.len - MARKET_GROUP_OFF - m.groupLen) % m.stride).toBe(0);
      expect((m.len - MARKET_GROUP_OFF - m.groupLen) / m.stride).toBe(m.effectiveE6.length);
    }
  });

  for (const m of fx.markets) {
    it(`${m.slab.slice(0, 8)} (${m.len} B, ${m.effectiveE6.length} slot): every asset reads the live effective_price at the prog-struct offset`, () => {
      const d = bytes(m);
      m.effectiveE6.forEach((want, i) => {
        expect(u64(d, progEffOff(m, i))).toBe(BigInt(want)); // pin is the raw prog-offset value, not the SDK's
        expect(readAssetEffectivePriceE6(d, i)).toBe(Number(want));
      });
      expect(readAssetEffectivePriceE6(d, m.effectiveE6.length)).toBeNull(); // one past the last slot
      expect(readAssetEffectivePriceE6(d, -1)).toBeNull();
    });
  }

  it("the 5-slot market keeps distinct per-asset prices apart (a wrong stride would read a neighbour)", () => {
    const m = fx.markets.find((x) => x.effectiveE6.length === 5)!;
    const d = bytes(m);
    expect(new Set([0, 1, 2].map((i) => readAssetEffectivePriceE6(d, i))).size).toBe(3);
    expect(readAssetEffectivePriceE6(d, 2)).toBe(69_000_079_418);
  });

  it("the neighbour fields are set apart, so the read is not one field off", () => {
    // On all 7 fixture assets (and all 117 in the 2026-12-12 scan) raw_oracle_target_price (+17), effective_price (+25) and fund_px_last (+33) hold the
    // same value, so a reader 8 B off would still match the pins above. Here the neighbours are overwritten.
    for (const m of fx.markets) {
      const d = bytes(m);
      const dv = new DataView(d.buffer, d.byteOffset, d.byteLength);
      m.effectiveE6.forEach((want, i) => {
        const off = progEffOff(m, i);
        expect(u64(d, off - 8)).toBe(BigInt(want)); // the live coincidence this case guards against
        expect(u64(d, off + 8)).toBe(BigInt(want));
        dv.setBigUint64(off - 8, 111_111_111n, true);
        dv.setBigUint64(off + 8, 222_222_222n, true);
      });
      m.effectiveE6.forEach((want, i) => expect(readAssetEffectivePriceE6(d, i)).toBe(Number(want)));
    }
  });

  it("the same real bytes with an unknown VERSION return null instead of a price", () => {
    for (const m of fx.markets) {
      const d = bytes(m);
      d[8] = 77;
      d[9] = 0;
      for (let i = 0; i < m.effectiveE6.length; i++) expect(readAssetEffectivePriceE6(d, i)).toBeNull();
    }
  });

  it("a zeroed market-sized account returns null", () => {
    // The 2026-12-12 scan found two all-zero 4059 B accounts owned by 6kpg2wi7; this is their shape.
    expect(readAssetEffectivePriceE6(new Uint8Array(4059), 0)).toBeNull();
  });
});
