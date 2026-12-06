/**
 * FILL decode width / sign / offset and fill-row mapping in src/parsers/v22FillEvents.ts.
 *
 * Every doc example has small positive sizes, a fee that fits in 63 bits, backing fee 0 and asset indexes below 256, so a
 * signed u64 read, a broken i128 half, a u8 asset read, an i128 (16-byte) fee read, or a fill row that drops |amount|, the size sign,
 * the backing fee or the record's asset index all decode the examples correctly. These cases use values that tell them apart.
 *
 * Record layout (offset from record start; record 0 starts at byte 100): asset u16 @0, gen u64 @2, flags u8 @10,
 * requested i128 @11, executed i128 @27, price u64 @43, quoted u64 @51, fee u64 @59, backing fee u64 @67.
 */
import { readFileSync } from "node:fs";
import { beforeEach, describe, expect, it } from "vitest";
import { Keypair, PublicKey } from "@solana/web3.js";
import { decodeFillEventBytes, decodeV22LogEvents, resetLogEventStats, type EventGate } from "../../src/parsers/v22FillEvents.js";
import type { RawInstruction } from "../../src/parsers/v22Events.js";

const M = new PublicKey(new Uint8Array(32).fill(1)).toBase58();
const DOC = JSON.parse(readFileSync(new URL("../fixtures/v22-fill-events-doc-examples.json", import.meta.url), "utf8")) as {
  examples: Record<string, { b64: string }>;
};
const raw = (name: string): Buffer => Buffer.from(DOC.examples[name].b64, "base64");
const R0 = 100; // first record
const U64_MAX = (1n << 64n) - 1n;

const W = Keypair.generate().publicKey.toBase58();
const wrappers = new Set([W]);
const ix = (tag: number): RawInstruction => ({ programId: W, accounts: [M], data: new Uint8Array([tag]), ixIndex: 0, innerIndex: -1 });
const gate: EventGate = { isKnownMarket: (s) => s === M, versionOf: () => null, generationOf: () => null };
const rowsOf = (buf: Buffer, tag: number) => {
  const logs = [`Program ${W} invoke [1]`, `Program data: ${buf.toString("base64")}`, `Program ${W} success`];
  const r = decodeV22LogEvents({ err: null, logMessages: logs }, [ix(tag)], wrappers, gate, { signature: "S" });
  expect(r.status).toBe("ok");
  return r.rows;
};
const fill = (buf: Buffer) => {
  const d = decodeFillEventBytes(new Uint8Array(buf));
  if (!d.ok || d.event.kind !== "fill") throw new Error(`not a fill: ${JSON.stringify(d, (_k, v) => (typeof v === "bigint" ? v.toString() : v))}`);
  return d.event;
};
const writeI128 = (b: Buffer, o: number, v: bigint): void => {
  b.writeBigUInt64LE(BigInt.asUintN(64, v), o);
  b.writeBigInt64LE(BigInt.asIntN(64, v >> 64n), o + 8);
};

beforeEach(() => resetLogEventStats());

describe("u64 fields are read unsigned", () => {
  it("fee_atoms = u64::MAX (the documented saturation value) and price >= 2^63 come back positive", () => {
    const b = raw("fill_clipped_tradecpi");
    b.writeBigUInt64LE(U64_MAX, R0 + 59);
    b.writeBigUInt64LE((1n << 63n) + 5n, R0 + 43);
    const r = fill(b).recs[0];
    expect(r.feeAtoms).toBe(U64_MAX);
    expect(r.priceE6).toBe((1n << 63n) + 5n);
  });
});

describe("i128 sizes decode across the full width", () => {
  it("executed_q = 2^64 + 2^63 + 1: low half with bit 63 set, high half 1", () => {
    const v = (1n << 64n) + (1n << 63n) + 1n;
    const b = raw("fill_clipped_tradecpi");
    writeI128(b, R0 + 27, v);
    expect(fill(b).recs[0].executedQ).toBe(v);
  });
});

describe("fee and backing fee are separate u64 fields", () => {
  it("fee 1,000 with backing fee 250 is decoded and stored apart", () => {
    const b = raw("fill_clipped_tradecpi");
    b.writeBigUInt64LE(1_000n, R0 + 59);
    b.writeBigUInt64LE(250n, R0 + 67);
    const r = fill(b).recs[0];
    expect([r.feeAtoms, r.backingFeeAtoms]).toEqual([1_000n, 250n]);
    const [row] = rowsOf(b, 10);
    expect(row.detail).toMatchObject({ fee_atoms_total: "1000", backing_fee_atoms: "250" });
  });
});

describe("asset index is a full u16 and is the record's own field", () => {
  it("batch legs with asset 5 and asset 300 decode and store as 5 and 300, not 0/1 or 5/44", () => {
    const b = raw("fill_batch_two_legs");
    b.writeUInt16LE(5, R0);
    b.writeUInt16LE(300, R0 + 75);
    expect(fill(b).recs.map((r) => r.assetIndex)).toEqual([5, 300]);
    expect(rowsOf(b, 67).map((r) => r.asset_index)).toEqual([5, 300]);
  });
});

describe("a short fill: amount is |executed|, detail.executed_q keeps the sign", () => {
  it("executed_q = -10,000,000", () => {
    const b = raw("fill_clipped_tradecpi");
    writeI128(b, R0 + 27, -10_000_000n);
    const [row] = rowsOf(b, 10);
    expect(row.amount).toBe("10000000");
    expect(row.detail).toMatchObject({ executed_q: "-10000000" });
  });
});

describe("header guards: exact FILL length, exact version, kind range", () => {
  it("one trailing byte after a FILL is bad_length", () => {
    const b = Buffer.concat([raw("fill_clipped_tradecpi"), Buffer.from([0])]);
    expect(decodeFillEventBytes(new Uint8Array(b))).toEqual({ ok: false, skip: "bad_length" });
  });
  it("version 0 is unknown_version, not decoded as version 1", () => {
    const b = raw("fill_clipped_tradecpi");
    b[1] = 0;
    expect(decodeFillEventBytes(new Uint8Array(b))).toEqual({ ok: false, skip: "unknown_version" });
  });
  it("kind 4 shaped like a MOVE is unknown_kind, not decoded as a MOVE", () => {
    const b = raw("move_earn_exit");
    b[0] = 4;
    expect(decodeFillEventBytes(new Uint8Array(b))).toEqual({ ok: false, skip: "unknown_kind" });
  });
});
