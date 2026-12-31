/**
 * A market the writer refuses must not get trade rows from the same transaction.
 *
 * insertMarketRow answers "exists_retired" (the slab's row on this network is retired: blocklist.ts drops its trades) or
 * "exists_other_network" (markets.slab_address is unique across networks, so this network's row cannot be created). Both rows
 * still satisfy the trades.slab_address foreign key, so a trade written for them lands: under a retired market, or as a devnet
 * trade hanging off another network's market row. The ingest path (src/lean/ingest.ts) calls recordLeanTransaction WITHOUT
 * isKnownMarket, so the writer's answer is the only signal the recorder has; it must win over the "known" default, and the
 * refused legs must be counted in tradesSkippedUnknownMarket. The events of the transaction are still written.
 *
 * The capture has no transaction that both creates a market and fills on it, so that transaction is the real decode of the
 * market creation plus the real decode of a fill on the same market (same slab), joined into one decoded transaction.
 */
import { describe, expect, it, vi } from "vitest";

const joined = vi.hoisted(() => ({ decoded: null as unknown }));
vi.mock("../../src/lean/decode.js", async (orig) => {
  const actual = await orig<typeof import("../../src/lean/decode.js")>();
  return { ...actual, decodeLeanTransaction: vi.fn((...a: Parameters<typeof actual.decodeLeanTransaction>) => joined.decoded ?? actual.decodeLeanTransaction(...a)) };
});

import { bySig, journey, programs, txs, decodeFixture } from "./fixture.js";
import { leanTxFromParsed, stateReaderFromBase64 } from "../../src/lean/tx.js";
import { recordLeanTransaction, type LeanRecorderDeps } from "../../src/services/leanRecorder.js";
import type { InsertMarketRowResult } from "../../src/db/insertMarketRow.js";
import type { LeanDecoded } from "../../src/lean/types.js";

const asTx = (sig: string) => {
  const t = bySig.get(sig)!;
  return { tx: leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime }), states: stateReaderFromBase64(t.accountStates) };
};
const fillSig = journey.find((r) => r.id === "M1.lena.short-BTC.0")!.sig!;
const fill = decodeFixture(bySig.get(fillSig)!);
const slab = fill.trades[0].slab_address;
const creation = decodeFixture(txs.find((t) => decodeFixture(t).markets.some((m) => m.row.slab_address === slab))!);
/** one transaction that creates the market and fills on it: markets of the creation, trades of the fill, the events of both */
const createAndFill: LeanDecoded = { ...fill, markets: creation.markets, events: [...creation.events, ...fill.events] };

function deps(market: InsertMarketRowResult): LeanRecorderDeps & { trades: unknown[][]; forgetTold: ReturnType<typeof vi.fn> } {
  const trades: unknown[][] = [];
  return {
    trades,
    insertMarketRow: vi.fn(async () => market),
    insertTradeRows: vi.fn(async (rows) => { trades.push(rows); return rows.map(() => ({})); }),
    insertLeanEvents: vi.fn(async (rows) => rows.length),
    upsertLpVaultEvents: vi.fn(async () => {}),
    forgetTold: vi.fn(),
  };
}

async function record(market: InsertMarketRowResult, decoded: LeanDecoded, opts?: { isKnownMarket?: (s: string) => boolean }) {
  joined.decoded = decoded;
  try {
    const d = deps(market);
    const { tx, states } = asTx(fillSig);
    const r = await recordLeanTransaction(tx, programs, states, d, opts);
    return { d, r };
  } finally {
    joined.decoded = null;
  }
}

describe("leanRecorder: create-and-fill in one transaction, as the ingest path calls it (no isKnownMarket)", () => {
  it("the joined transaction really is one market + its fill", () => {
    expect(createAndFill.markets.map((m) => m.row.slab_address)).toEqual([slab]);
    expect(createAndFill.trades.length).toBeGreaterThan(0);
    expect(createAndFill.trades.every((t) => t.slab_address === slab)).toBe(true);
  });

  it.each(["inserted", "exists"] as const)("%s: the fill is written", async (answer) => {
    const { d, r } = await record(answer, createAndFill);
    expect(d.trades).toEqual([createAndFill.trades]);
    expect(d.forgetTold).toHaveBeenCalledWith(fillSig);
    expect([r.tradesWritten, r.tradesSkippedUnknownMarket, r.eventsWritten]).toEqual([createAndFill.trades.length, 0, createAndFill.events.length]);
  });

  it.each(["exists_retired", "exists_other_network"] as const)("%s: the fill is NOT written, it is counted, the events still are", async (answer) => {
    const { d, r } = await record(answer, createAndFill);
    expect(d.insertTradeRows).not.toHaveBeenCalled();
    expect(d.forgetTold).not.toHaveBeenCalled();
    expect(r.tradesWritten).toBe(0);
    expect(r.tradesSkippedUnknownMarket).toBe(createAndFill.trades.length);
    expect(d.insertLeanEvents).toHaveBeenCalledWith(createAndFill.events);
    expect(r.eventsWritten).toBe(createAndFill.events.length);
  });

  it.each(["exists_retired", "exists_other_network"] as const)("%s: the writer's refusal also wins over a caller that says the market is known", async (answer) => {
    const { d, r } = await record(answer, createAndFill, { isKnownMarket: () => true });
    expect(d.insertTradeRows).not.toHaveBeenCalled();
    expect(d.forgetTold).not.toHaveBeenCalled();
    expect(r.tradesSkippedUnknownMarket).toBe(createAndFill.trades.length);
    expect(r.eventsWritten).toBe(createAndFill.events.length);
  });

  it("a refusal of one market leaves the fills of another market in the same transaction alone", async () => {
    const other = { ...createAndFill.trades[0], slab_address: "OtherMarket1111111111111111111111111111111", leg_index: 99 };
    const { d, r } = await record("exists_retired", { ...createAndFill, trades: [...createAndFill.trades, other] });
    expect(d.trades).toEqual([[other]]);
    expect(d.forgetTold).not.toHaveBeenCalled();
    expect([r.tradesWritten, r.tradesSkippedUnknownMarket]).toEqual([1, createAndFill.trades.length]);
  });
});

describe("leanRecorder: a later fill (no market row in the transaction)", () => {
  it("without isKnownMarket the recorder has no signal and passes the fill to the writer (unchanged)", async () => {
    const { d, r } = await record("inserted", { ...fill, markets: [] });
    expect(d.insertMarketRow).not.toHaveBeenCalled();
    expect(d.trades).toEqual([fill.trades]);
    expect(r.tradesSkippedUnknownMarket).toBe(0);
  });
});
