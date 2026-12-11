/**
 * Held-window alert: a trade poll window that stays un-committed for K consecutive polls raises an alert (error log +
 * Sentry tag `indexer-window-held`), naming the skip signatures still buffered in that window. The alert is cheap and
 * changes no indexing behaviour: held windows still write NO skip records. Mass-skip holds are excluded (the breaker
 * alerts for those). A commit clears the count.
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import { readFileSync } from "node:fs";
import { PublicKey } from "@solana/web3.js";

vi.hoisted(() => {
  process.env.INDEXER_BREAKER_ALERT_POLLS = "3";
});

const PROGRAM = "ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB";
const getAccountInfo = vi.fn();
const getSignaturesForAddress = vi.fn();
const getParsedTransactions = vi.fn();
const getParsedTransaction = vi.fn();
const captureException = vi.hoisted(() => vi.fn());
vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return {
    ...actual,
    config: { ...actual.config, allProgramIds: ["ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB"] },
    getConnection: vi.fn(() => ({ getAccountInfo, getSignaturesForAddress, getParsedTransactions, getParsedTransaction })),
    withRetry: vi.fn(async (fn: () => Promise<unknown>) => fn()),
    captureException,
  };
});
const recordSkipped = vi.fn(async (_rows: Array<{ signature: string }>) => {});
vi.mock("../src/lib/skippedSignatures.js", () => ({
  recordSkippedSignatures: (...a: unknown[]) => recordSkipped(...(a as [Array<{ signature: string }>])),
  assertSkippedSignatureSinkReady: vi.fn(),
}));
vi.mock("../src/db/insertTradeRow.js", () => ({ insertTradeRow: vi.fn(async () => true) }));
vi.mock("../src/db/storedLegs.js", async (orig) => ({
  ...(await orig<typeof import("../src/db/storedLegs.js")>()),
  fetchStoredLegs: vi.fn(async () => []),
  fetchStoredLegsMany: vi.fn(async () => null),
}));
import { TradeIndexerPolling } from "../src/services/TradeIndexer.js";

const V2_ERR = Object.assign(
  new Error("failed to get transaction: Transaction version (2) is not supported by the requesting client. Please try the request again with the following configuration parameter: \"maxSupportedTransactionVersion\": 2"),
  { code: -32015 },
);
const T429 = () => new Error("429 Too Many Requests");
const sig = (tag: string) => tag.padEnd(88, "1");
/** A readable transaction that touches nothing (no instructions): processed, indexes nothing, records nothing. */
const emptyTx = () => ({ slot: 1, blockTime: 1, meta: { err: null, logMessages: [], innerInstructions: [] }, transaction: { message: { instructions: [] } } });

/** Distinct slab per test: the held-window tracker is module-level. */
const slabKey = (fill: number) => new PublicKey(new Uint8Array(32).fill(fill)).toBase58();
const SLAB_A = slabKey(1);
const SLAB_B = slabKey(2);
const SLAB_C = slabKey(3);
const SLAB_D = slabKey(4);
const SLAB_E = slabKey(5);

/**
 * Wire one window (oldest-first `sigs`). `poison` sigs are unreadable (-32015) forever; `transient` sigs fail with a 429
 * on their own fetch; `batchFail` sigs make the BATCH call fail with a 429 (no isolation). `txFor` overrides a tx body.
 */
function wire(sigs: string[], o: { poison?: Set<string>; transient?: Set<string>; batchFail?: Set<string>; txFor?: (s: string) => unknown } = {}) {
  const tx = (s: string) => (o.txFor?.(s) ?? emptyTx());
  getSignaturesForAddress.mockResolvedValue([...sigs].reverse().map((s) => ({ signature: s, err: null })));
  getParsedTransactions.mockImplementation(async (list: string[]) => {
    if (list.some((s) => o.batchFail?.has(s))) throw T429();
    if (list.some((s) => o.poison?.has(s))) throw V2_ERR; // web3.js throws for the WHOLE batch
    return list.map(tx);
  });
  getParsedTransaction.mockImplementation(async (s: string) => {
    if (o.poison?.has(s)) throw V2_ERR;
    if (o.transient?.has(s)) throw T429();
    return tx(s);
  });
}
async function poll(idx: any, slab: string): Promise<string | undefined> {
  await idx.indexTradesForSlab(slab);
  return idx.lastSignature.get(slab);
}
const held = () => captureException.mock.calls.filter((c) => c[1]?.tags?.context === "indexer-window-held");

beforeEach(() => {
  recordSkipped.mockClear();
  captureException.mockClear();
  getAccountInfo.mockReset();
  getSignaturesForAddress.mockReset();
  getParsedTransactions.mockReset();
  getParsedTransaction.mockReset();
});

describe("held-window alert: a trade window held for K consecutive polls", () => {
  it("alerts once at K consecutive held polls, naming the pending poison pill", async () => {
    const p = sig("P");
    const batch1 = [p, ...Array.from({ length: 9 }, (_, i) => sig(`A${i}`))]; // TX_BATCH_SIZE = 10
    const late = sig("Z");
    const window = [...batch1, late];
    wire(window, { poison: new Set([p]), batchFail: new Set([late]) });
    const idx: any = new TradeIndexerPolling();
    expect(await poll(idx, SLAB_A)).toBeUndefined();
    expect(await poll(idx, SLAB_A)).toBeUndefined();
    expect(held()).toEqual([]);

    expect(await poll(idx, SLAB_A)).toBeUndefined();
    expect(held().length).toBe(1);
    expect(held()[0][1].extra).toEqual({ slab: SLAB_A, polls: 3, pendingSkips: [p] });
    expect(recordSkipped).not.toHaveBeenCalled();
  });

  it("repeats only at multiples of K", async () => {
    const p = sig("P");
    const batch1 = [p, ...Array.from({ length: 9 }, (_, i) => sig(`A${i}`))];
    const late = sig("Z");
    wire([...batch1, late], { poison: new Set([p]), batchFail: new Set([late]) });
    const idx: any = new TradeIndexerPolling();
    for (let i = 0; i < 6; i++) await poll(idx, SLAB_B);
    expect(held().length).toBe(2);
    expect(held().map((c) => c[1].extra.polls)).toEqual([3, 6]);
    expect(recordSkipped).not.toHaveBeenCalled();
  });

  it("a commit resets the count", async () => {
    const a = sig("A"), b = sig("B"), c = sig("C"), d = sig("D");
    const idx: any = new TradeIndexerPolling();

    // Window 1: newest B fails on the batch call, held for 2 polls.
    wire([a, b], { batchFail: new Set([b]) });
    expect(await poll(idx, SLAB_C)).toBeUndefined();
    expect(await poll(idx, SLAB_C)).toBeUndefined();

    // RPC healthy: the window commits and the cursor advances to B.
    wire([a, b]);
    expect(await poll(idx, SLAB_C)).toBe(b);

    // Window 2: a NEW newest signature D fails on the batch call, held for 2 polls: no alert yet.
    wire([b, c, d], { batchFail: new Set([d]) });
    expect(await poll(idx, SLAB_C)).toBe(b);
    expect(await poll(idx, SLAB_C)).toBe(b);
    expect(held()).toEqual([]);

    // Third held poll since the commit: exactly one alert.
    expect(await poll(idx, SLAB_C)).toBe(b);
    expect(held().length).toBe(1);
  });

  it("mass-skip holds do not count (the breaker alerts for those)", async () => {
    const p1 = sig("P1"), p2 = sig("P2");
    wire([p1, p2], { poison: new Set([p1, p2]) });
    const idx: any = new TradeIndexerPolling();
    for (let i = 0; i < 3; i++) expect(await poll(idx, SLAB_D)).toBeUndefined();
    expect(held()).toEqual([]);
    expect(captureException.mock.calls.some((c) => c[1]?.tags?.context === "indexer-breaker-held")).toBe(true);
    expect(recordSkipped).not.toHaveBeenCalled();
  });

  it("a CtxReadRetry hold followed by a commit never alerts", async () => {
    const PROG = PROGRAM;
    const pk = (s: string) => new PublicKey(s);
    const fx = (n: string) => JSON.parse(readFileSync(new URL(`./fixtures/tradecpi/${n}.json`, import.meta.url), "utf8"));
    const asWeb3 = (f: any) => {
      const tx = f.tx;
      return {
        slot: tx.slot, blockTime: tx.blockTime,
        meta: { err: null, logMessages: [], innerInstructions: tx.meta.innerInstructions.map((g: any) => ({ index: g.index, instructions: g.instructions.map((i: any) => ({ ...i, programId: pk(i.programId), accounts: (i.accounts ?? []).map(pk) })) })) },
        transaction: { message: { instructions: tx.transaction.message.instructions.map((i: any) => (i.parsed ? i : { ...i, programId: pk(i.programId), accounts: (i.accounts ?? []).map(pk) })) } },
      };
    };
    const f = fx("clipFull");
    const slab = f.tx.transaction.message.instructions.find((i: any) => i.programId === PROG && i.data.length > 100).accounts[1] as string;
    const p = sig("P");
    const txFor = (s: string) => (s === f.sig ? asWeb3(f) : undefined);
    wire([p, f.sig], { poison: new Set([p]), txFor });
    getAccountInfo.mockRejectedValue(new Error("429"));
    const idx: any = new TradeIndexerPolling();
    expect(await poll(idx, slab)).toBeUndefined();
    expect(await poll(idx, slab)).toBe(f.sig); // the retry falls back to the request size and the window commits
    expect(held()).toEqual([]);
  });
});
