/**
 * Killers for the lot_exp hold on the BatchTradeCpi poll path (TradeIndexer.processTransaction).
 * Each case pins one behaviour the existing lotScale-* specs leave open:
 *  - batch legs on asset N are priced with asset N's lot_exp, not asset 0's
 *  - the batch fee is computed on the per-lot price of the leg's own asset (same USD fee at lot 6 as at lot 0)
 *  - an exhausted batch hold writes no leg (never a lot-0 price) and records the signature for re-index
 *  - a successful pass resets the hold count (shared with the single TradeCpi path), so a later outage gets fresh holds
 *  - a batch re-pass skips legs that are already stored instead of writing them again
 * Setup follows tests/lotScale-batch-hold.test.ts (same partial TradeCpi fixture, hand-built batch tx).
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import { readFileSync } from "node:fs";
import { PublicKey } from "@solana/web3.js";

const PROGRAM = "ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB";
const getAccountInfo = vi.fn();
vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, config: { ...actual.config, allProgramIds: ["ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB"] }, getConnection: vi.fn(() => ({ getAccountInfo })), withRetry: vi.fn(async (fn: () => Promise<unknown>) => fn()) };
});
const recordSkipped = vi.fn(async () => undefined);
vi.mock("../../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: (...a: unknown[]) => recordSkipped(...(a as [])), assertSkippedSignatureSinkReady: vi.fn() }));
vi.mock("../../src/db/insertTradeRow.js", () => {
  const insertTradeRow = vi.fn(async (_row?: unknown) => true);
  const insertTradeRows = vi.fn(async (rows: unknown[]) => { const out: unknown[] = []; for (const r of rows) if (await insertTradeRow(r)) out.push(r); return out; });
  const tradeKey = (r: { tx_signature: string | null; asset_index: number; leg_index: number }) => `${r.tx_signature ?? ""}|${r.asset_index}|${r.leg_index}`;
  return { insertTradeRow, insertTradeRows, tradeKey };
});
vi.mock("../../src/db/storedLegs.js", async (orig) => ({
  ...(await orig<typeof import("../../src/db/storedLegs.js")>()),
  fetchStoredLegs: vi.fn(async () => []),
  fetchStoredLegsMany: vi.fn(async () => null),
}));
import { insertTradeRow } from "../../src/db/insertTradeRow.js";
import { fetchStoredLegs } from "../../src/db/storedLegs.js";
import { TradeIndexerPolling } from "../../src/services/TradeIndexer.js";
import { resetLotExpCache } from "../../src/parsers/lotScale.js";
import { buildMarket, LAYOUT_V22 } from "../helpers/v22Fixtures.js";

const fx = (n: string) => JSON.parse(readFileSync(new URL(`../fixtures/tradecpi/${n}.json`, import.meta.url), "utf8"));
const pk = (s: string) => new PublicKey(s);
function asWeb3(f: any) {
  const tx = f.tx;
  return {
    slot: tx.slot, blockTime: tx.blockTime,
    meta: { err: null, logMessages: [], innerInstructions: tx.meta.innerInstructions.map((g: any) => ({ index: g.index, instructions: g.instructions.map((i: any) => ({ ...i, programId: pk(i.programId), accounts: (i.accounts ?? []).map(pk) })) })) },
    transaction: { message: { instructions: tx.transaction.message.instructions.map((i: any) => i.parsed ? i : ({ ...i, programId: pk(i.programId), accounts: (i.accounts ?? []).map(pk) })) } },
  };
}
const f = fx("partial");
const wireIx = f.tx.transaction.message.instructions.find((i: any) => i.programId === PROGRAM && i.data.length > 100);
const SLAB: string = wireIx.accounts[1];
const MATCHER: string = wireIx.accounts[4];
function enc58(bytes: Uint8Array): string {
  const A = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
  let zeros = 0; while (zeros < bytes.length && bytes[zeros] === 0) zeros++;
  const d: number[] = [];
  for (let i = zeros; i < bytes.length; i++) { let c = bytes[i]; for (let j = 0; j < d.length; j++) { c += d[j] << 8; d[j] = c % 58; c = (c / 58) | 0; } while (c > 0) { d.push(c % 58); c = (c / 58) | 0; } }
  return "1".repeat(zeros) + d.reverse().map((x) => A[x]).join("");
}
/**
 * Two-leg BatchTradeCpi (tag 67) on one asset, as in lotScale-batch-hold's batchTx, with the asset index and
 * fee bps parameterised. The matcher returns an exact fill at priceE6 = 100_000_000 for each leg.
 */
function batchTx(asset = 0, feeBps = 0n) {
  const wire = Buffer.alloc(2 + 2 * 42);
  wire[0] = 67; wire[1] = 2;
  for (let i = 0; i < 2; i++) { const o = 2 + i * 42; wire.writeUInt16LE(asset, o); wire.writeBigUInt64LE(5_000_000n, o + 10); wire.writeBigUInt64LE(feeBps, o + 26); }
  const call = Buffer.alloc(18 + 26 * 2);
  call[0] = 3; call[1] = 2; call.writeBigUInt64LE(77n, 2); call.writeBigUInt64LE(9n, 10);
  for (let i = 0; i < 2; i++) { const o = 18 + i * 26; call.writeUInt16LE(asset, o); call.writeBigUInt64LE(100_000_000n, o + 2); call.writeBigUInt64LE(5_000_000n, o + 10); }
  const ret = Buffer.alloc(128);
  for (let i = 0; i < 2; i++) {
    const o = i * 64;
    ret.writeUInt32LE(3, o); ret.writeUInt32LE(1, o + 4); ret.writeBigUInt64LE(100_000_000n, o + 8); ret.writeBigUInt64LE(4_000_000n, o + 16);
    ret.writeBigUInt64LE(77n, o + 32); ret.writeBigUInt64LE(9n, o + 40); ret.writeBigUInt64LE(100_000_000n, o + 48); ret.writeBigUInt64LE(0n, o + 56);
  }
  return {
    slot: 1, blockTime: 1,
    meta: { err: null, logMessages: [], returnData: { programId: MATCHER, data: [ret.toString("base64"), "base64"] }, innerInstructions: [{ index: 0, instructions: [{ programId: pk(MATCHER), accounts: [], data: enc58(call) }] }] },
    transaction: { message: { instructions: [{ programId: pk(PROGRAM), accounts: wireIx.accounts.map(pk), data: enc58(wire) }] } },
  };
}
/** v2.2 market bytes with a lot_exp per asset slot. */
function slabBytes(lots: number[]): Buffer {
  const d = buildMarket(LAYOUT_V22, { slots: Math.max(2, lots.length) });
  lots.forEach((lot, a) => { d[LAYOUT_V22.marketGroupOff + LAYOUT_V22.marketGroupLen + a * LAYOUT_V22.assetSlotStride + LAYOUT_V22.wrapperSlot.profileLotExp] = lot; });
  return Buffer.from(d);
}
function rpc(slab: Buffer | "throw") {
  getAccountInfo.mockImplementation(async (key: any) => {
    if (key.toBase58() === f.ctx) return { data: Buffer.from(f.ctxReturnHex.padEnd(640, "0"), "hex") };
    if (key.toBase58() !== SLAB) return { data: Buffer.alloc(0) };
    if (slab === "throw") throw new Error("rpc down");
    return { data: slab };
  });
}
const written = () => vi.mocked(insertTradeRow).mock.calls.map((c) => c[0] as any);
const single = (ix: any) => ix.processTransaction(asWeb3(f), f.sig, SLAB, new Set([PROGRAM]));
const batch = (ix: any, asset = 0, fee = 0n) => ix.processTransaction(batchTx(asset, fee), f.sig, SLAB, new Set([PROGRAM]));

describe("TradeIndexer batch lot_exp hold killers", () => {
  beforeEach(() => {
    vi.mocked(fetchStoredLegs).mockImplementation(async () => []);
    resetLotExpCache();
    vi.mocked(insertTradeRow).mockClear();
    getAccountInfo.mockReset();
    recordSkipped.mockClear();
  });

  it("batch legs on asset 1 are priced with asset 1's lot_exp (6), not asset 0's (0)", async () => {
    rpc(slabBytes([0, 6]));
    await batch(new TradeIndexerPolling() as any, 1);
    const rows = written();
    expect(rows.map((r) => r.asset_index)).toEqual([1, 1]);
    // priceE6 100_000_000 per lot at lot_exp 6 -> 100 / 10^6 per token. At lot 0 it would be 100 (10^6 off).
    for (const r of rows) expect(r.price).toBeCloseTo(100e-6, 12);
  });

  it("batch fee uses the leg's own asset per-lot price: asset 1 at lot 6 (asset 0 at lot 0) pays the same USD fee as at lot 0", async () => {
    // Same asset (1) both passes: this hand-built batch decodes as an upper-bound fill on asset 1, so its
    // written size differs from asset 0's exact fill; only the lot may change between the two passes.
    rpc(slabBytes([0, 0]));
    await batch(new TradeIndexerPolling() as any, 1, 10n);
    const fee0 = written()[0].fee;
    expect(fee0).toBeGreaterThan(0);

    resetLotExpCache();
    vi.mocked(insertTradeRow).mockClear();
    // Asset 0 stays at lot 0, so a fee read keyed by asset 0 (or a fee at lot 0) is 10^6 too small.
    rpc(slabBytes([0, 6]));
    await batch(new TradeIndexerPolling() as any, 1, 10n);
    const rows = written();
    expect(rows.map((r) => r.asset_index)).toEqual([1, 1]);
    for (const r of rows) expect(r.fee).toBeCloseTo(fee0, 12);
  });

  it("an exhausted batch hold writes no leg and records the signature for re-index", async () => {
    rpc("throw");
    const ix: any = new TradeIndexerPolling();
    for (let i = 0; i < 5; i++) await expect(batch(ix)).rejects.toThrow(/will be retried/);
    await batch(ix);
    expect(written()).toEqual([]);
    expect(recordSkipped).toHaveBeenCalledTimes(1);
    expect(recordSkipped).toHaveBeenCalledWith([expect.objectContaining({ signature: f.sig, error: expect.stringContaining("lot_exp") })]);
  });

  it("a successful pass resets the hold count (single TradeCpi path, shared counter): a later outage gets 5 fresh holds", async () => {
    const ix: any = new TradeIndexerPolling();
    rpc("throw");
    for (let i = 0; i < 3; i++) await expect(single(ix)).rejects.toThrow(/will be retried/);
    rpc(slabBytes([6, 6]));
    await single(ix);
    expect(written()).toHaveLength(1);

    resetLotExpCache();
    vi.mocked(insertTradeRow).mockClear();
    rpc("throw");
    for (let i = 0; i < 5; i++) await expect(single(ix)).rejects.toThrow(/will be retried/);
    expect(written()).toEqual([]);
  });

  it("a batch re-pass skips legs that are already stored", async () => {
    rpc(slabBytes([6, 6]));
    const ix: any = new TradeIndexerPolling();
    await batch(ix);
    expect(written()).toHaveLength(2);
    const stored = written().map((r) => ({ slab_address: r.slab_address, asset_index: r.asset_index, leg_index: r.leg_index, trader: r.trader, side: r.side, size: r.size, is_liquidation: false }));
    vi.mocked(fetchStoredLegs).mockImplementation(async () => stored as any);
    vi.mocked(insertTradeRow).mockClear();
    await batch(ix);
    expect(written()).toEqual([]);
  });
});
