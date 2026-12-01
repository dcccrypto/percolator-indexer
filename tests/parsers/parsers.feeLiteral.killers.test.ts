/**
 * Mutation killers for literal survivors in src/parsers that change a stored fee, price or v22_events amount
 * (report idx-mutation-score-parsers-20261120.md §3a, census IDX-REPORT-UNLANDEDKILLERSCENSUS at f1844f2).
 * Each test fails against at least one mutant that every existing test importing the module let through:
 *   K3  percolatorTxParser.ts computeFeeUsd `priceUsd <= 0` -> `<= 1`   (sub-$1 asset loses trades.fee)
 *   K4  percolatorTxParser.ts computeFeeUsd `feeBps <= 0` -> `<= 1`     (1 bps fee dropped)
 *   K5  v22FillEvents.ts backing_fee_atoms `o + 67` -> `o + 66`
 *   K7  v22FillEvents.ts `b[0] > 3` -> `> 4`                              (kind 4 decoded as a MOVE)
 *   K10 v22FillEvents.ts i128 hi word `o + 8` -> `o + 7` / `<< 64n` -> `<< 63n` / hi LE -> BE
 *   K8  markPrice.ts `assetIndex >= g.slotCount` -> `>` / `false`        (partial trailing slot read as a price)
 *   K9  markPrice.ts `v <= 0n` -> `<= 1n` / `1_000_000_000_000n` -> `999_999_999_999n`
 * The base code is correct on every case here.
 */
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { decodeFillEventBytes } from "../../src/parsers/v22FillEvents.js";
import { computeFeeUsd } from "../../src/parsers/percolatorTxParser.js";
import { readAssetEffectivePriceE6 } from "../../src/parsers/markPrice.js";
import { buildMarket, LAYOUT_V22 } from "../helpers/v22Fixtures.js";

const DOC = JSON.parse(readFileSync(new URL("../fixtures/v22-fill-events-doc-examples.json", import.meta.url), "utf8")) as {
  examples: Record<string, { b64: string }>;
};
const ex = (name: string): Buffer => Buffer.from(DOC.examples[name].b64, "base64");

/** FILL_FIXED_LEN: the first fill record starts here. */
const REC0 = 100;

/** v2.2 market with `slots` full asset slots plus a partial trailing slot (shorter than one stride) whose effective_price bytes are set. */
function marketWithPartialTail(slots: number, prices: bigint[], tailPrice: bigint): Uint8Array {
  const L = LAYOUT_V22;
  const full = buildMarket(L, { slots });
  const effAt = (i: number) => L.marketGroupOff + L.marketGroupLen + i * L.assetSlotStride + L.wrapperSlotLen + L.assetState.effectivePrice;
  const d = new Uint8Array(effAt(slots) + 8 + 1); // ends inside slot `slots`, so slotCount stays `slots`
  d.set(full);
  const dv = new DataView(d.buffer);
  prices.forEach((p, i) => dv.setBigUint64(effAt(i), p, true));
  dv.setBigUint64(effAt(slots), tailPrice, true);
  return d;
}

function decodeFill(b: Buffer) {
  const d = decodeFillEventBytes(new Uint8Array(b));
  if (!d.ok || d.event.kind !== "fill") throw new Error(`not a fill: ${JSON.stringify(d.ok ? d.event.kind : d.skip)}`);
  return d.event;
}

describe("computeFeeUsd (stored trades.fee)", () => {
  it("K3: a sub-$1 price still has a fee", () => {
    // 10 units x $0.50 = $5 notional, 30 bps -> $0.015
    expect(computeFeeUsd(10_000_000n, 0.5, 30)).toBeCloseTo(0.015, 12);
    // exactly $1 is also priced
    expect(computeFeeUsd(1_000_000n, 1, 100)).toBeCloseTo(0.01, 12);
  });

  it("K4: a 1 bps fee is charged", () => {
    // 1 unit x $100 = $100 notional, 1 bps -> $0.01
    expect(computeFeeUsd(1_000_000n, 100, 1)).toBeCloseTo(0.01, 12);
  });
});

describe("v22 FILL event byte offsets (v22_events detail + amount)", () => {
  it("K5: a non-zero backing fee is read at its own offset, next to fee_atoms", () => {
    const b = ex("fill_clipped_tradecpi");
    b.writeBigUInt64LE(1_000n, REC0 + 59); // fee_atoms
    b.writeBigUInt64LE(5_000n, REC0 + 67); // backing_fee_atoms
    const rec = decodeFill(b).recs[0];
    expect(rec.feeAtoms).toBe(1_000n);
    expect(rec.backingFeeAtoms).toBe(5_000n);
  });

  it("K10: an executed_q above 2^64 round-trips (hi word offset, shift and byte order)", () => {
    const b = ex("fill_clipped_tradecpi");
    const q = (1n << 64n) + 5n; // hi word = 1, lo word = 5
    b.writeBigUInt64LE(q & ((1n << 64n) - 1n), REC0 + 27);
    b.writeBigInt64LE(q >> 64n, REC0 + 35);
    expect(decodeFill(b).recs[0].executedQ).toBe(q);
  });
});

describe("v22 event kind gate", () => {
  it("K7: an unknown kind 4 with a MOVE-sized body is skipped, not decoded as a MOVE", () => {
    const b = Buffer.alloc(62);
    b[0] = 4; b[1] = 1; b[2] = 77; b.fill(1, 3, 35); b[35] = 1; b.writeUInt16LE(0xffff, 36);
    b.writeBigUInt64LE(9_000_000n, 38);
    expect(decodeFillEventBytes(new Uint8Array(b))).toEqual({ ok: false, skip: "unknown_kind" });
  });
});

describe("readAssetEffectivePriceE6 (stored trades.price on v2.2 fills)", () => {
  it("K8: a partial trailing slot on a longer account is not a price source", () => {
    const d = marketWithPartialTail(3, [150_000_000n, 2_500_000n, 91_000_000n], 42_000_000n);
    expect(readAssetEffectivePriceE6(d, 2)).toBe(91_000_000);
    expect(readAssetEffectivePriceE6(d, 3)).toBeNull();
  });

  it("K9: the price range is (0, 1e12) exclusive at both edges", () => {
    const at = (p: bigint) => readAssetEffectivePriceE6(marketWithPartialTail(1, [p], 0n), 0);
    expect(at(1n)).toBe(1);
    expect(at(999_999_999_999n)).toBe(999_999_999_999);
    expect(at(1_000_000_000_000n)).toBeNull();
    expect(at(0n)).toBeNull();
  });
});
