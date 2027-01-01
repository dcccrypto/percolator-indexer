/**
 * Regression tests for market-figure truth fixes on PR #601 (checked against percolator-lean rw/launch + rw/devnet-core).
 */
import { describe, expect, it } from "vitest";
import { PublicKey } from "@solana/web3.js";
import { programsOf } from "../../src/lean/config.js";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { RW_MARKET_SIZE, RwMktOff } from "../../src/lean/layout.js";
import { Indexer } from "../../src/lean/live.js";
import { readyOf } from "../../src/lean/health.js";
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

describe("dropped confirmed block is purged from trades, candles, and never blocks /ready", () => {
  const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
  const b58 = (d: Uint8Array) => {
    const digits: number[] = [];
    let zeros = 0; while (zeros < d.length && d[zeros] === 0) zeros++;
    for (let i = zeros; i < d.length; i++) {
      let carry = d[i];
      for (let j = 0; j < digits.length; j++) { carry += digits[j] << 8; digits[j] = carry % 58; carry = (carry / 58) | 0; }
      while (carry > 0) { digits.push(carry % 58); carry = (carry / 58) | 0; }
    }
    return "1".repeat(zeros) + digits.reverse().map((x) => B58[x]).join("");
  };

  it("purges dropped trade and its candle sample on the next pass, and catch-up/restart stays /ready=true", async () => {
    const programs = programsFromJson({ core: CORE, dex: DEX, coreRules: "rewrite-v1" });
    const d = new Uint8Array(19);
    const dv = new DataView(d.buffer);
    d[0] = 11; dv.setBigUint64(3, 5_000_000n, true); dv.setBigUint64(11, 100_000_000n, true);
    const makeParsed = (sig: string, slot: number, blockTime: number, trade = false) => ({
      signature: sig,
      slot,
      response: {
        slot,
        blockTime,
        transaction: {
          signatures: [sig],
          message: {
            accountKeys: [DEX, BUYER_PFL, SELLER_PFL, BUYER, SELLER, MKT1, CORE].map((pubkey) => ({ pubkey })),
            instructions: trade ? [{ programId: CORE, accounts: [DEX, BUYER_PFL, SELLER_PFL, BUYER, SELLER, MKT1], data: b58(d), stackHeight: 1 }] : [],
          },
        },
        meta: { err: null, innerInstructions: [], logMessages: [], preTokenBalances: [], postTokenBalances: [] },
      },
    });
    let now = 1_800_000_000_000;
    const txs = [makeParsed("baseTx", 100, now / 1000 - 60, false), makeParsed("droppedTrade", 105, now / 1000 - 10, true)];
    let dropped = false;
    const rpc: RpcCall = async (method, params) => {
      const visible = dropped ? txs.filter((x) => x.signature !== "droppedTrade") : txs;
      if (method === "getSignaturesForAddress") {
        const [, o] = params as [string, { limit: number; before?: string }];
        let l = [...visible].reverse();
        if (o.before) { const i = l.findIndex((x) => x.signature === o.before); l = i < 0 ? [] : l.slice(i + 1); }
        return l.slice(0, o.limit).map((x) => ({ signature: x.signature, slot: x.slot, err: null }));
      }
      if (method === "getTransaction") return visible.find((x) => x.signature === params[0])?.response ?? null;
      if (method === "getBlocks") return visible.map((x) => x.slot).filter((s) => s >= (params[0] as number) && s <= (params[1] as number));
      if (method === "getBlock") { const i = visible.findIndex((x) => x.slot === params[0]); return { parentSlot: i > 0 ? visible[i - 1].slot : 0, signatures: [visible[i].signature] }; }
      if (method === "getMultipleAccounts") return { context: { slot: 110 }, value: (params[0] as string[]).map(() => null) };
      if (method === "getRecentPerformanceSamples") return [];
      throw new Error(method);
    };
    const store = new LocalLeanStore(":memory:");
    const data = new MarketData(store.db, {}, [{ market: MKT1 }], () => now);
    const start = () => new Indexer({ store, rpc, programs, sources: [DEX], pollMs: 30_000, market: { data, dex: DEX }, now: () => now });
    const idx = start();
    await idx.pass();
    await idx.pass();
    // Sample at canonical slot 100 ($100) and dropped slot 105 ($999)
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 100n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 100);
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 999_000_000n, lastOracleSlot: 105n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 105);
    expect((data.stats(idx.complete()).markets[MKT1] as any).volume24hE6).toBe("500000000");
    expect((data.stats(idx.complete()).markets[MKT1] as any).high24hE6).toBe("999000000");

    // Slot 105 is dropped; canonical chain moves to slot 110 ($101)
    dropped = true;
    txs.push(makeParsed("canon110", 110, now / 1000, false));
    expect(await idx.pass()).not.toBeNull();
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 101_000_000n, lastOracleSlot: 110n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 110);

    // Phantom trade AND bogus $999 candle from dropped slot 105 are both purged!
    const m = data.stats(idx.complete()).markets[MKT1] as any;
    expect(m.volume24hE6).toBe("0");
    expect(m.trades24h).toBe(0);
    expect(m.high24hE6).toBe("101000000");
    expect(store.seen("droppedTrade")).toBe(false);
    expect(store.trades({ market: MKT1, limit: 10 })).toEqual([]);
    expect(data.candles(MKT1, 60, undefined, idx.complete()).every((c) => c.h !== "999000000" && c.v === "0")).toBe(true);

    // Catch-up / restart succeeds immediately without ListingCut or /ready=false
    store.setMeta("unread", "0");
    store.catchUp();
    const idx2 = start();
    expect(await idx2.pass()).not.toBeNull();
    expect(store.cutListings()).toEqual([]);
    expect(idx2.behind).toBe(false);
    expect(idx2.complete()).toBe(true);
    expect(readyOf({ now, startedAt: now, lastPass: idx2.lastPass, progressAt: idx2.lastPass, passes: idx2.passes, behind: idx2.behind, backfilled: store.getMeta("backfilled"), skipped: store.skipped() }).ready).toBe(true);
  });

  it("rolls back a dropped fork candle when canonical lastOracleSlot regresses (even without any trade)", () => {
    let t = 1_800_000_000_000;
    const store = new LocalLeanStore(":memory:");
    const data = new MarketData(store.db, {}, [{ market: MKT1 }], () => t);
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 100n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 100);
    t += 400;
    // Dropped fork block at slot 101 shows mark = $999
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 999_000_000n, lastOracleSlot: 101n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 101);
    t += 400;
    // Canonical chain at slot 102 still has lastOracleSlot = 100 (proving slot 101 was dropped!)
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 100n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 102);
    t += 400;
    // Canonical chain at slot 103 moves mark to $101
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 101_000_000n, lastOracleSlot: 103n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 103);
    const m = data.stats(true).markets[MKT1] as any;
    expect(m.markE6).toBe("101000000");
    expect(m.high24hE6).toBe("101000000");
    expect(data.candles(MKT1, 60, undefined, true)[0].h).toBe("101000000");
  });
});

describe("funding longsPaid, CloseMarket OI=0, and feed-close indexE6", () => {
  const EIGHT_H = 28_800_000;

  it("2-step cut-and-clear (1/1 -> 1/2 -> 0/0) with 0 funding cross-checks short side and returns unknown (null) instead of +2376% phantom funding", () => {
    let t = 1_800_000_000_000;
    const store = new LocalLeanStore(":memory:");
    const data = new MarketData(store.db, {}, [{ market: MKT1 }], () => t);
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 10n, kLong: K0, kShort: K0, oiLong: 10_000_000n, oiShort: 10_000_000n, rawLong: 10_000_000n, rawShort: 10_000_000n }), owner: CORE }, 10);
    t += 30_000;
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 20n, kLong: K0, kShort: K0, oiLong: 10_000_000n, oiShort: 10_000_000n, rawLong: 10_000_000n, rawShort: 10_000_000n }), owner: CORE }, 20);
    t += EIGHT_H - 390_000;
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 90n, kLong: K0, kShort: K0, oiLong: 10_000_000n, oiShort: 10_000_000n, rawLong: 10_000_000n, rawShort: 10_000_000n }), owner: CORE }, 90);
    t += 420_000;
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 100n, kLong: K0, kShort: K0, oiLong: 10_000_000n, oiShort: 10_000_000n, rawLong: 10_000_000n, rawShort: 10_000_000n }), owner: CORE }, 100);
    t += 2000;
    // ADL cut 1/2 -> +1% move (0 funding) -> all closed 0/0: kLong += 5e9, kShort -= 10e9
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 101_000_000n, lastOracleSlot: 105n, kLong: K0 + 5_000_000_000n, kShort: K0 - 10_000_000_000n, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 105);
    const m = data.stats(true).markets[MKT1] as any;
    expect(m.fundingPaidLast8hE6).toBeNull();
    expect(m.funding8hE6).toBeNull();
  });

  it("empty-to-empty with open -> funding -> close between two samples preserves real funding paid", () => {
    let t = 1_800_000_000_000;
    const store = new LocalLeanStore(":memory:");
    const data = new MarketData(store.db, {}, [{ market: MKT1 }], () => t);
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 10n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 10);
    t += EIGHT_H - 30_000;
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 90n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 90);
    t += 60_000;
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 100n, kLong: K0, kShort: K0, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 100);
    t += 4000;
    data.apply(MKT1, { data: makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 110n, kLong: K0 - 100_000_000n, kShort: K0 + 100_000_000n, oiLong: 0n, oiShort: 0n, rawLong: 0n, rawShort: 0n }), owner: CORE }, 110);
    const m = data.stats(true).markets[MKT1] as any;
    expect(m.fundingPaidLast8hE6).toBe("100");
    // 100 E6 paid over 100 slots inside the 5-min rate window (10->90, 90->100, 100->110) * 72,000 slots/8h = 72,000 E6/8h
    expect(m.funding8hE6).toBe("72000");
  });

  it("CloseMarket (apply null) zeroes oiLongE6/oiShortE6, and closing a feed clears stale indexE6", () => {
    const store = new LocalLeanStore(":memory:");
    const relayPda = PublicKey.findProgramAddressSync([Buffer.from("frly"), new PublicKey(RELAY_CFG).toBuffer()], new PublicKey(RELAY))[0].toBase58();
    const data = new MarketData(store.db, { feedRelay: RELAY }, [{ market: MKT1, cfg: RELAY_CFG }], () => 1_800_000_000_000);
    const mkt = makeRwMarket({ markPrice: 100_000_000n, lastOracleSlot: 100n, kLong: K0, kShort: K0, oiLong: 5_000_000n, oiShort: 5_000_000n, rawLong: 5_000_000n, rawShort: 5_000_000n });
    mkt.set(new PublicKey(relayPda).toBytes(), RwMktOff.oracleAuth);
    data.apply(MKT1, { data: mkt, owner: CORE }, 100);
    const rl = new Uint8Array(352); rl.set(Buffer.from("FRLY"), 0); rl[6] = 0; rl.set(new PublicKey(SRC).toBytes(), 40); rl.set(new PublicKey(MKT1).toBytes(), 232);
    data.apply(RELAY_CFG, { data: rl, owner: RELAY }, 100);
    const feed = new Uint8Array(576); feed.set(Buffer.from("PFR2"), 0); new DataView(feed.buffer).setBigUint64(8, 102_500_000n, true);
    data.apply(SRC, { data: feed, owner: pk(30) }, 100);
    expect((data.stats(true).markets[MKT1] as any).indexE6).toBe("102500000");

    // Feed closes -> indexE6 clears to null
    data.apply(SRC, null, 105);
    expect((data.stats(true).markets[MKT1] as any).indexE6).toBeNull();

    // Market closes (CloseMarket requires activeLegs=0 => OI=0 on chain) -> OI zeroes
    data.apply(MKT1, null, 110);
    const m = data.stats(true).markets[MKT1] as any;
    expect(m.status).toBe("ended");
    expect(m.oiLongE6).toBe("0");
    expect(m.oiShortE6).toBe("0");
  });
});

describe("Indexer.complete() on fetch errors and >40k-sigs lookback termination", () => {
  it("complete() returns false while a fetch error blocks newer trades", async () => {
    const programs = programsFromJson({ core: CORE, dex: DEX, coreRules: "rewrite-v1" });
    let now = 1_800_000_000_000;
    const sigs = [{ signature: "ok1", slot: 100, err: null }];
    const rpc: RpcCall = async (method, params) => {
      if (method === "getSignaturesForAddress") return [...sigs].reverse();
      if (method === "getTransaction") {
        if (params[0] === "stuck") return null;
        return { slot: 100, blockTime: now / 1000, transaction: { signatures: [params[0]], message: { accountKeys: [{ pubkey: DEX }], instructions: [] } }, meta: { err: null, innerInstructions: [], logMessages: [], preTokenBalances: [], postTokenBalances: [] } };
      }
      throw new Error(method);
    };
    const store = new LocalLeanStore(":memory:");
    const idx = new Indexer({ store, rpc, programs, sources: [DEX], pollMs: 30_000, now: () => now });
    await idx.pass(); await idx.pass();
    expect(idx.complete()).toBe(true);
    sigs.push({ signature: "stuck", slot: 101, err: null }, { signature: "newerTrade", slot: 102, err: null });
    now += 30_000;
    await idx.pass();
    expect(idx.failing).toBe(true);
    expect(store.seen("newerTrade")).toBe(false);
    expect(idx.complete()).toBe(true); // the last good figures stand for two whole passes
    now += 30_000; await idx.pass();
    now += 30_000; await idx.pass();
    expect(idx.failing).toBe(true);
    expect(idx.complete()).toBe(false);
  });

  it("lookback with >40k signatures inside 5,000 slots finishes cleanly instead of looping forever", async () => {
    const programs = programsFromJson({ core: CORE, dex: DEX, coreRules: "rewrite-v1" });
    let now = 1_800_000_000_000;
    let phase = 0;
    const rpc: RpcCall = async (method, params) => {
      if (method === "getSignaturesForAddress") {
        const [, o] = params as [string, { limit: number; before?: string }];
        if (phase === 0) return [{ signature: "s10000", slot: 10000, err: null }];
        const page = o.before ? Number(o.before.slice(1)) + 1 : 0;
        if (page >= 41) return [];
        const slot = page === 0 ? 9999 : 9999 - page;
        return Array.from({ length: 1000 }, (_, i) => ({
          signature: i === 0 && page === 0 ? "s10001" : i === 1 && page === 0 ? "s10000" : i === 999 ? `p${page}` : `x${page}_${i}`,
          slot: i === 0 && page === 0 ? 10001 : i === 1 && page === 0 ? 10000 : slot,
          err: null,
        }));
      }
      if (method === "getTransaction") return { slot: 10001, blockTime: now / 1000, transaction: { signatures: [params[0]], message: { accountKeys: [{ pubkey: DEX }], instructions: [] } }, meta: { err: null, innerInstructions: [], logMessages: [], preTokenBalances: [], postTokenBalances: [] } };
      throw new Error(method);
    };
    const store = new LocalLeanStore(":memory:");
    const idx = new Indexer({ store, rpc, programs, sources: [DEX], pollMs: 30_000, now: () => now });
    await idx.pass(); await idx.pass();
    store.seen = () => true;
    phase = 1;
    now += 601_000;
    const r1 = await idx.pass();
    expect(r1?.truncated).toBe(true);
    expect(idx.behind).toBe(true);
    // Catch-up pass completes the deep lookback with full maxPages, updating lastLook so the next steady pass does not loop
    const r2 = await idx.pass();
    expect(r2?.truncated).toBe(false);
    expect(idx.behind).toBe(false);
    const r3 = await idx.pass();
    expect(r3?.truncated).toBe(false);
    expect(idx.behind).toBe(false);
  });
});
