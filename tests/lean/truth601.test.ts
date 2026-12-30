/**
 * Regression tests for market-figure truth fixes on PR #601 (checked against percolator-lean rw/launch + rw/devnet-core).
 */
import { describe, expect, it } from "vitest";
import { PublicKey } from "@solana/web3.js";
import { programsOf } from "../../src/lean/config.js";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { programsFromJson } from "../../src/lean/ingest.js";
import { RW_MARKET_SIZE, RwMktOff } from "../../src/lean/layout.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { recordLeanTransaction } from "../../src/services/leanRecorder.js";
import type { LeanTx } from "../../src/lean/types.js";

process.env.NETWORK ??= "devnet";
const pk = (n: number) => {
  const b = new Uint8Array(32);
  b[0] = n & 0xff;
  b[1] = (n >> 8) & 0xff;
  b[31] = 1;
  return new PublicKey(b).toBase58();
};

const CORE = pk(1), DEX = pk(2), MKT1 = pk(3), MKT2 = pk(4), BUYER_PFL = pk(5), SELLER_PFL = pk(6), BUYER = pk(7), SELLER = pk(8), ORACLE = pk(9), RELAY = pk(10), RELAY_CFG = pk(11), SRC = pk(12);
process.env.PROGRAM_ID ??= CORE;

describe("relay_crank K units under rewrite-v1", () => {
  it("programsOf(rewrite-v1) propagates relayKUnitsFromSlot (defaulting to 0) and decode uses K units without 10,000x inflation", () => {
    const stack = {
      coreRules: "rewrite-v1",
      dex: DEX,
      programs: {
        percolator: { id: CORE },
        insurance_module: { id: "NOT_DEPLOYED" },
        reward_module: { id: "NOT_DEPLOYED" },
        launcher: { id: "NOT_DEPLOYED" },
        feed_relay: { id: RELAY },
        risk_controller: { id: "NOT_DEPLOYED" },
        propamm: { id: "NOT_DEPLOYED" },
        oracle_adapter: { id: "NOT_DEPLOYED" },
      },
    };
    const cfg = programsOf(stack);
    expect(cfg.relayKUnitsFromSlot).toBe(0);
    expect(programsOf({ ...stack, relayKUnitsFromSlot: 42 }).relayKUnitsFromSlot).toBe(42);
    expect(() => programsOf({ ...stack, relayKUnitsFromSlot: -1 })).toThrow(/relayKUnitsFromSlot/);

    // Direct decode under rewrite-v1 (even without relayKUnitsFromSlot set explicitly) must treat fundE6 as K units (NewPrice.lean:51, FeedRelay.lean:2867)
    const programs = programsFromJson({ ...cfg.programs, dex: cfg.dex, coreRules: cfg.coreRules });
    const upd = new Uint8Array(18);
    const dv = new DataView(upd.buffer);
    upd[0] = 4; dv.setBigUint64(1, 100_000_000n, true); upd[9] = 0; dv.setBigUint64(10, 50_000n, true); // 50,000 K units = 5 E6 price units
    const tx: LeanTx = {
      signature: "crankTx",
      slot: 500,
      blockTime: 1_800_000_000,
      failed: false,
      feePayer: BUYER,
      signers: [BUYER],
      instructions: [{
        programId: RELAY,
        accounts: [RELAY_CFG, MKT1, SRC, ORACLE, CORE, pk(20)],
        data: new Uint8Array([3]),
        stackHeight: 1,
        inner: [{ programId: CORE, accounts: [MKT1, ORACLE], data: upd, stackHeight: 2 }],
      }],
      logs: null,
      tokenDeltas: new Map(),
    };
    const dec = decodeLeanTransaction(tx, programs, () => undefined, { ownsAccount: (k) => k === MKT1 } as any);
    const ev = dec.events.find((e) => e.kind === "relay_crank")!;
    expect((ev.detail as any).fund_k).toBe("50000");
    expect((ev.detail as any).fund_units_e6).toBe("5");
    expect(ev.amount).toBe("5");
  });
});

describe("multi-market unresolved fills do not collide on lean_events PK", () => {
  it("both markets in a 2-market Trade (price=0, no pre-state) keep their unresolved_fill row and report null volume/trades", async () => {
    const store = new LocalLeanStore(":memory:");
    const programs = programsFromJson({ core: CORE, dex: DEX, coreRules: "rewrite-v1" });
    const d = new Uint8Array(1 + 18 * 2);
    const dv = new DataView(d.buffer);
    d[0] = 11;
    dv.setBigUint64(1 + 2, 1_000_000n, true); // MKT1 qty=1e6, price=0
    dv.setBigUint64(1 + 18 + 2, 2_000_000n, true); // MKT2 qty=2e6, price=0
    const nowSec = 1_800_000_000;
    const tx: LeanTx = {
      signature: "multiMktUnresolved",
      slot: 500,
      blockTime: nowSec,
      failed: false,
      feePayer: BUYER,
      signers: [BUYER, SELLER],
      instructions: [{ programId: CORE, accounts: [DEX, BUYER_PFL, SELLER_PFL, BUYER, SELLER, MKT1, MKT2], data: d, stackHeight: 1, inner: [] }],
      logs: null,
      tokenDeltas: new Map(),
    };
    await recordLeanTransaction(tx, programs, () => undefined, store.deps());
    const events = store.events({ kind: "unresolved_fill", limit: 10 }) as any[];
    expect(events.map((e) => e.slab_address).sort()).toEqual([MKT1, MKT2].sort());
    const data = new MarketData(store.db, {}, [{ market: MKT1 }, { market: MKT2 }], () => nowSec * 1000 + 5000);
    const stats = data.stats(true).markets as Record<string, any>;
    expect(stats[MKT1].volume24hE6).toBeNull();
    expect(stats[MKT1].trades24h).toBeNull();
    expect(stats[MKT2].volume24hE6).toBeNull();
    expect(stats[MKT2].trades24h).toBeNull();
  });
});

function makeRwMarket(o: {
  status?: number;
  markPrice: bigint;
  lastOracleSlot: bigint;
  kLong: bigint;
  kShort: bigint;
  oiLong: bigint;
  oiShort: bigint;
  rawLong: bigint;
  rawShort: bigint;
  tradeFeeBps?: bigint;
  rewardAccrued?: bigint;
}): Uint8Array {
  const b = new Uint8Array(RW_MARKET_SIZE);
  const v = new DataView(b.buffer);
  b.set(Buffer.from("MKTP"), 0);
  b[RwMktOff.status] = o.status ?? 0;
  v.setBigUint64(RwMktOff.marketId, 1n, true);
  b.set(new PublicKey(DEX).toBytes(), RwMktOff.dex);
  b.set(new PublicKey(ORACLE).toBytes(), RwMktOff.oracleAuth);
  v.setBigUint64(RwMktOff.tradeFeeBps, o.tradeFeeBps ?? 10n, true);
  v.setBigUint64(RwMktOff.markPrice, o.markPrice, true);
  v.setBigUint64(RwMktOff.lastOracleSlot, o.lastOracleSlot, true);
  v.setBigUint64(304, o.kLong, true);
  v.setBigUint64(312, o.kShort, true);
  v.setBigUint64(320, o.oiLong, true);
  v.setBigUint64(328, o.oiShort, true);
  v.setBigUint64(336, o.rawLong, true);
  v.setBigUint64(344, o.rawShort, true);
  v.setBigUint64(RwMktOff.rewardAccrued, o.rewardAccrued ?? 0n, true);
  return b;
}

const K0 = 1_000_000_000_000_000_000n;

describe("trades.fee under rewrite-v1 (TradeMoney.lean)", () => {
  const programs = programsFromJson({ core: CORE, dex: DEX, coreRules: "rewrite-v1" });
  const tradeData = (qty: bigint, price: bigint, buyerOnly = 0, sellerOnly = 0) => {
    const d = new Uint8Array(19);
    const dv = new DataView(d.buffer);
    d[0] = 11; d[1] = buyerOnly; d[2] = sellerOnly;
    dv.setBigUint64(3, qty, true);
    dv.setBigUint64(11, price, true);
    return d;
  };
  const makeTx = (ixs: Uint8Array[]): LeanTx => ({
    signature: `feeTx${ixs.length}`,
    slot: 500,
    blockTime: 1_800_000_000,
    failed: false,
    feePayer: BUYER,
    signers: [BUYER, SELLER],
    instructions: ixs.map((data) => ({ programId: CORE, accounts: [DEX, BUYER_PFL, SELLER_PFL, BUYER, SELLER, MKT1], data, stackHeight: 1, inner: [] })),
    logs: null,
    tokenDeltas: new Map(),
  });

  it("writes null (not 0) when fee is unknown (live post-only on tradeFeeBps>0, or 2 fills on 1 market), and 0 when proven (tradeFeeBps=0 or both-reduce close)", () => {
    const pre = makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 499n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n, tradeFeeBps: 10n, rewardAccrued: 0n });
    const post = makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 499n, kLong: K0, kShort: K0, oiLong: 10_000_000n, oiShort: 10_000_000n, rawLong: 10_000_000n, rawShort: 10_000_000n, tradeFeeBps: 10n, rewardAccrued: 2_000_000n });
    const zeroFeeMkt = makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 499n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n, tradeFeeBps: 0n, rewardAccrued: 0n });

    // Live RPC (post-only) on tradeFeeBps=10 market: fee is unknown -> null (not 0!)
    const live = decodeLeanTransaction(makeTx([tradeData(10_000_000n, 100_000_000n)]), programs, (k) => (k === MKT1 ? { post } : undefined));
    expect(live.trades[0].fee).toBeNull();
    expect(live.events.find((e) => e.kind === "fill")!.detail.fee_atoms).toBeNull();

    // Live RPC (post-only) on tradeFeeBps=10 market when BOTH sides only reduce (TradeMoney.lean: opens=0, over=0 => 0 fee)
    const bothClose = decodeLeanTransaction(makeTx([tradeData(10_000_000n, 100_000_000n, 1, 1)]), programs, (k) => (k === MKT1 ? { post } : undefined));
    expect(bothClose.trades[0].fee).toBe(0);
    expect(bothClose.events.find((e) => e.kind === "fill")!.detail.fee_atoms).toBe("0");

    // Live RPC (post-only) on tradeFeeBps=0 market: proven 0
    const free = decodeLeanTransaction(makeTx([tradeData(10_000_000n, 100_000_000n)]), programs, (k) => (k === MKT1 ? { post: zeroFeeMkt } : undefined));
    expect(free.trades[0].fee).toBe(0);

    // Pre+post on 1 fill: exact market fee credited to rewardAccrued ($2 total across both sides)
    const replay = decodeLeanTransaction(makeTx([tradeData(10_000_000n, 100_000_000n)]), programs, (k) => (k === MKT1 ? { pre, post } : undefined));
    expect(replay.trades[0].fee).toBe(2);

    // 2 fills on 1 market in 1 tx: cannot attribute per-fill -> null (not 0!)
    const twoFills = decodeLeanTransaction(makeTx([tradeData(10_000_000n, 100_000_000n), tradeData(10_000_000n, 100_000_000n)]), programs, (k) => (k === MKT1 ? { pre, post } : undefined));
    expect(twoFills.trades.map((t) => t.fee)).toEqual([null, null]);
  });
});
