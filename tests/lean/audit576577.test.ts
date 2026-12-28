/**
 * Regression tests for percolator-indexer #576 (a per-instruction fact taken from a transaction-wide delta) and #577 (a Launcher Unverify recorded
 * without its market; a one-shot listing change dropped because the log does not line up with the instruction list).
 * Each "bug" test fails on 78117ee (the base of this branch) and passes on the fix.
 */
import { describe, expect, it, vi } from "vitest";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});

import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { encodeBase58 } from "../../src/lib/base58.js";
import { CORE_OP, LegOff, MAGIC, MktOff, MARKET_SIZE, PORTFOLIO_SIZE, PflOff, RW_CORE_OP, RW_MARKET_SIZE, RW_PORTFOLIO_SIZE, RwLegOff, RwMktOff, RwPflOff, SIDE, VAULT_OP } from "../../src/lean/layout.js";
import type { LeanTopIx, LeanTx, PositionContext, StateReader } from "../../src/lean/types.js";

const key = (n: number) => { const b = new Uint8Array(32); b[0] = n; b[31] = n; return { bytes: b, b58: encodeBase58(b) }; };
const wU32 = (b: Uint8Array, o: number, v: number) => new DataView(b.buffer).setUint32(o, v, true);
const wU64 = (b: Uint8Array, o: number, v: bigint) => new DataView(b.buffer).setBigUint64(o, v, true);

const core = key(1), dex = key(2), mkt = key(3), victim = key(4), liqTok = key(5), mint = key(6), vault = key(7), tokProg = key(8), owner = key(9);
const TOTAL = 300_000_000n, PARTIAL = 150_000_000n;

function mkTx(instructions: LeanTopIx[], extra: Partial<LeanTx> = {}): LeanTx {
  return { signature: "sig", slot: 1, blockTime: 1, failed: false, feePayer: owner.b58, signers: [owner.b58], instructions, tokenDeltas: new Map(), logs: null, ...extra };
}

describe("#576 one liquidation's size is the transaction-wide close", () => {
  const programs = { core: new Set([core.b58]) } as never;
  const pre = new Uint8Array(PORTFOLIO_SIZE), post = new Uint8Array(PORTFOLIO_SIZE);
  for (const [b, raw, side] of [[pre, TOTAL, SIDE.LONG], [post, 0n, SIDE.FLAT]] as const) {
    wU32(b, PflOff.magic, MAGIC.PORTFOLIO); b.set(owner.bytes, PflOff.owner); b.set(dex.bytes, PflOff.dex); wU64(b, PflOff.capital, 1_000_000_000n);
    const base = PflOff.headerSize; b[base + LegOff.active] = 1; b[base + LegOff.side] = side; wU64(b, base + LegOff.marketId, 7n); b.set(mkt.bytes, base + LegOff.market); wU64(b, base + LegOff.rawBasis, raw);
  }
  const m = new Uint8Array(MARKET_SIZE); wU32(m, MktOff.magic, MAGIC.MARKET); wU64(m, MktOff.marketId, 7n); m.set(dex.bytes, MktOff.dex); wU64(m, MktOff.markPrice, 100_000_000n);
  const states: StateReader = (k) => (k === victim.b58 ? { pre, post } : k === mkt.b58 ? { post: m } : undefined);
  const accts = [dex.b58, mkt.b58, victim.b58, liqTok.b58, mint.b58, vault.b58, tokProg.b58];
  const liqIx = (): LeanTopIx => { const data = new Uint8Array(10); data[0] = CORE_OP.Liquidate; wU64(data, 2, PARTIAL); return { programId: core.b58, accounts: accts, data, stackHeight: 1, inner: [] }; };

  it("control: one Liquidate reports the whole close once", () => {
    const d = decodeLeanTransaction(mkTx([liqIx()]), programs, states);
    expect(d.trades.filter((t) => t.is_liquidation).map((t) => t.size)).toEqual([TOTAL.toString()]);
  });
  it("two Liquidates on the same leg: no row carries the combined close, and the marker says why", () => {
    const d = decodeLeanTransaction(mkTx([liqIx(), liqIx()]), programs, states);
    expect(d.trades.filter((t) => t.is_liquidation)).toEqual([]);
    expect(d.unresolved.filter((u) => u.op === "Liquidate").length).toBe(2);
    expect(d.unresolved[0].reason).toMatch(/not attributable/);
  });
  it("a RefreshLeg of the victim in the same transaction does not hide the liquidation (the keeper bundles one)", () => {
    const refresh: LeanTopIx = { programId: core.b58, accounts: [dex.b58, key(30).b58, victim.b58], data: new Uint8Array([CORE_OP.RefreshLeg]), stackHeight: 1, inner: [] };
    const d = decodeLeanTransaction(mkTx([refresh, liqIx()]), programs, states);
    expect(d.trades.filter((t) => t.is_liquidation).map((t) => t.size)).toEqual([TOTAL.toString()]);
  });
  it("an unrelated transfer into the liquidator's token account does not become the liquidator fee", () => {
    const tokenDeltas = new Map([[liqTok.b58, { mint: mint.b58, owner: owner.b58, pre: 0n, post: 7_000_000n }]]);
    const noise: LeanTopIx = { programId: tokProg.b58, accounts: [key(20).b58, liqTok.b58, owner.b58], data: new Uint8Array([3, 1, 0, 0, 0, 0, 0, 0, 0]), stackHeight: 1, inner: [] };
    const alone = decodeLeanTransaction(mkTx([liqIx()], { tokenDeltas }), programs, states);
    expect(alone.trades[0].fee).toBe(7); // control: nothing else touches the account
    const mixed = decodeLeanTransaction(mkTx([liqIx(), noise], { tokenDeltas }), programs, states);
    expect(mixed.trades[0].fee).toBe(0);
    expect(mixed.unresolved.some((u) => /fee written as 0/.test(u.reason))).toBe(true);
  });
});

describe("#576 rewrite-v1: the same close in one transaction", () => {
  const programs = { core: new Set([core.b58]), dex: dex.b58, coreRules: "rewrite-v1" } as never;
  const pfl = (raw: bigint, side: number) => {
    const b = new Uint8Array(RW_PORTFOLIO_SIZE);
    wU32(b, 0, MAGIC.PORTFOLIO); b.set(owner.bytes, RwPflOff.owner); b.set(dex.bytes, RwPflOff.dex); wU64(b, RwPflOff.capital, 1_000_000_000n);
    const base = RwPflOff.headerSize; b[base + RwLegOff.active] = 1; b[base + RwLegOff.side] = side; wU64(b, base + RwLegOff.marketId, 7n); b.set(mkt.bytes, base + RwLegOff.market); wU64(b, base + RwLegOff.rawBasis, raw);
    return b;
  };
  const m = new Uint8Array(RW_MARKET_SIZE); wU32(m, 0, MAGIC.MARKET); wU64(m, RwMktOff.marketId, 7n); m.set(dex.bytes, RwMktOff.dex); wU64(m, RwMktOff.markPrice, 100_000_000n);
  const states: StateReader = (k) => (k === victim.b58 ? { pre: pfl(TOTAL, SIDE.LONG), post: pfl(0n, SIDE.FLAT) } : k === mkt.b58 ? { post: m } : undefined);
  // nothing in the transaction says what a Core Op 12 closed, and the accounts a node shows do not decide it
  const ctx: PositionContext = { ownsAccount: () => true, ownerOfPortfolio: () => owner.b58, windDownSlot: () => null, netPosition: () => null, heldSide: () => "long" };
  const liq = (): LeanTopIx => ({ programId: core.b58, accounts: [dex.b58, victim.b58, mkt.b58], data: new Uint8Array([RW_CORE_OP.Liquidate]), stackHeight: 1, inner: [] });
  it("control: one Liquidate reports the close once", () => {
    const d = decodeLeanTransaction(mkTx([liq()]), programs, states, ctx);
    expect(d.trades.filter((t) => t.is_liquidation).map((t) => [t.trader, t.size, t.side])).toEqual([[owner.b58, null, null]]);
  });
  it("a RefreshLeg of the victim before the Liquidate: the row is still written", () => {
    const refresh: LeanTopIx = { programId: core.b58, accounts: [dex.b58, victim.b58, mkt.b58], data: new Uint8Array([RW_CORE_OP.RefreshLeg]), stackHeight: 1, inner: [] };
    const d = decodeLeanTransaction(mkTx([refresh, liq()]), programs, states, ctx);
    expect(d.trades.filter((t) => t.is_liquidation).map((t) => [t.trader, t.size, t.side])).toEqual([[owner.b58, null, null]]);
    expect(d.unresolved).toMatchObject([{ op: "Liquidate", unknown: ["size", "side"] }]);
  });
  it("two Liquidates of the same portfolio: no row, a marker each", () => {
    const d = decodeLeanTransaction(mkTx([liq(), liq()]), programs, states, ctx);
    expect(d.trades.filter((t) => t.is_liquidation)).toEqual([]);
    expect(d.unresolved.filter((u) => u.op === "Liquidate").length).toBe(2);
  });
});

describe("#576 vault redemption: an unrelated transfer into the destination is not the payout", () => {
  const vaultProg = key(50), vaultAcc = key(51), receipt = key(52), destTok = key(54);
  const programs = { core: new Set([core.b58]), vault: new Set([vaultProg.b58]) } as never;
  const withdraw = (): LeanTopIx => { const data = new Uint8Array(9); data[0] = VAULT_OP.WithdrawVault; wU64(data, 1, 500_000n); return { programId: vaultProg.b58, accounts: [vaultAcc.b58, receipt.b58, owner.b58, destTok.b58], data, stackHeight: 1, inner: [] }; };
  const deltas = (post: bigint) => new Map([[destTok.b58, { mint: "m", owner: owner.b58, pre: 0n, post }]]);
  it("control: the delta is the payout when nothing else names the account", () => {
    const d = decodeLeanTransaction(mkTx([withdraw()], { tokenDeltas: deltas(1_000_000n) }), programs, () => undefined);
    expect(d.lpVaultEvents.filter((e) => e.kind === "execute_redeem").map((e) => e.collateralAtoms)).toEqual([1_000_000n]);
  });
  it("another instruction names the destination: the payout is not read from the delta", () => {
    const noise: LeanTopIx = { programId: tokProg.b58, accounts: [key(21).b58, destTok.b58, owner.b58], data: new Uint8Array([3, 1, 0, 0, 0, 0, 0, 0, 0]), stackHeight: 1, inner: [] };
    const d = decodeLeanTransaction(mkTx([withdraw(), noise], { tokenDeltas: deltas(6_000_000n) }), programs, () => undefined);
    expect(d.lpVaultEvents.filter((e) => e.kind === "execute_redeem")).toEqual([]);
    expect(d.unresolved.length).toBe(1);
  });
});

describe("#577 Launcher Unverify", () => {
  const launcher = key(60), record = key(61), other = key(62), slab = key(63);
  const programs = { core: new Set([core.b58]), launcher: new Set([launcher.b58]) } as never;
  const ix = (op: number, accounts: string[]): LeanTopIx => ({ programId: launcher.b58, accounts, data: new Uint8Array([op]), stackHeight: 1, inner: [] });
  const ctx = (known: boolean): PositionContext => ({ ownerOfPortfolio: () => null, windDownSlot: () => null, netPosition: () => null, ownsAccount: () => true, marketOfLauncherRecord: (r) => (known && r === record.b58 ? slab.b58 : null) }) as unknown as PositionContext;
  it("a plain Unverify carries the market its record was made for", () => {
    const d = decodeLeanTransaction(mkTx([ix(7, [other.b58, record.b58])]), programs, () => undefined, ctx(true));
    expect(d.marketStatus.map((s) => [s.status, s.slab_address])).toEqual([["unverified", slab.b58]]);
    expect(d.events.find((e) => e.kind === "market_unverified")?.slab_address).toBe(slab.b58);
  });
  it("a record the recorder does not know is a visible marker, not a silent null", () => {
    const d = decodeLeanTransaction(mkTx([ix(7, [other.b58, record.b58])]), programs, () => undefined, ctx(false));
    expect(d.marketStatus).toEqual([]);
    expect(d.unresolved.length).toBe(1);
    expect(d.events.filter((e) => e.kind === "market_unverified").map((e) => e.slab_address ?? null)).toEqual([null]); // the event is kept, as before
  });
  it("a precompile before the Launcher call (no invoke line) does not hide its EVT_UNVERIFY", () => {
    const ed = { programId: "Ed25519SigVerify111111111111111111111111111", accounts: [], data: new Uint8Array([1]), stackHeight: 1, inner: [] } as LeanTopIx;
    const evt = `Program log: 0x62, 0x0, 0x0, 0x0, 0x0`; // tag 98 = EVT_UNVERIFY
    const logs = [`Program ${launcher.b58} invoke [1]`, evt, `Program ${launcher.b58} success`];
    const d = decodeLeanTransaction(mkTx([ed, ix(9, [other.b58, record.b58, slab.b58])], { logs }), programs, () => undefined, ctx(true));
    expect(d.marketStatus.map((s) => [s.status, s.slab_address, s.evidence])).toEqual([["unverified", slab.b58, "log"]]);
  });
  it("a truncated log cannot veto a one-shot listing change: the instruction itself is the evidence", () => {
    const logs = [`Program ${launcher.b58} invoke [1]`, "Log truncated"];
    const d = decodeLeanTransaction(mkTx([ix(9, [other.b58, record.b58, slab.b58])], { logs }), programs, () => undefined, ctx(true));
    expect(d.marketStatus.map((s) => [s.status, s.evidence])).toEqual([["unverified", "ix"]]);
  });
  it("a whole, aligned log without the event still refuses (the instruction did nothing)", () => {
    const logs = [`Program ${launcher.b58} invoke [1]`, `Program ${launcher.b58} success`];
    const d = decodeLeanTransaction(mkTx([ix(9, [other.b58, record.b58, slab.b58])], { logs }), programs, () => undefined, ctx(true));
    expect(d.marketStatus).toEqual([]);
    expect(d.unresolved.length).toBe(1);
  });
});
