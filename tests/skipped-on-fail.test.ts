/**
 * OP-IDX-SKIPPED-ON-FAIL: a skip record means "the cursor moved past this signature without indexing it".
 *
 * On the poll path a signature may only be recorded in skipped_signatures when the window that contains it COMMITS
 * (every batch fetched and processed, cursor about to advance), and before the cursor advances. A window that is abandoned
 * (fetch failed, mass-skip hold, matcher-context hold) records nothing: the cursor is held, the whole window is re-read
 * next poll, and the poll that finally commits records each skip once.
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import { readFileSync } from "node:fs";
import { PublicKey } from "@solana/web3.js";

const PROGRAM = "ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB";
const getAccountInfo = vi.fn();
const getSignaturesForAddress = vi.fn();
const getParsedTransactions = vi.fn();
const getParsedTransaction = vi.fn();
vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return {
    ...actual,
    config: { ...actual.config, allProgramIds: ["ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB"] },
    getConnection: vi.fn(() => ({ getAccountInfo, getSignaturesForAddress, getParsedTransactions, getParsedTransaction })),
    withRetry: vi.fn(async (fn: () => Promise<unknown>) => fn()),
  };
});
// Each record call also captures the slab cursor at that moment (records must precede the cursor commit).
const cursorAtRecord: Array<string | undefined> = [];
let currentIdx: any = null;
let currentSlab = "";
const recordSkipped = vi.fn(async (_rows: Array<{ signature: string }>) => {
  cursorAtRecord.push(currentIdx?.lastSignature.get(currentSlab));
});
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
import { fetchParsedTxsTolerant } from "../src/lib/tolerantTxFetch.js";
import { TradeIndexerPolling } from "../src/services/TradeIndexer.js";

const V2_ERR = Object.assign(
  new Error("failed to get transaction: Transaction version (2) is not supported by the requesting client. Please try the request again with the following configuration parameter: \"maxSupportedTransactionVersion\": 2"),
  { code: -32015 },
);
const T429 = () => new Error("429 Too Many Requests");
const SLAB = "11111111111111111111111111111111";
const sig = (tag: string) => tag.padEnd(88, "1");
/** A readable transaction that touches nothing (no instructions): processed, indexes nothing, records nothing. */
const emptyTx = () => ({ slot: 1, blockTime: 1, meta: { err: null, logMessages: [], innerInstructions: [] }, transaction: { message: { instructions: [] } } });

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
async function poll(idx: any, slab = SLAB): Promise<string | undefined> {
  currentIdx = idx;
  currentSlab = slab;
  await idx.indexTradesForSlab(slab);
  return idx.lastSignature.get(slab);
}
const recordedSigs = () => recordSkipped.mock.calls.flatMap((c) => c[0].map((r) => r.signature));

beforeEach(() => {
  recordSkipped.mockClear();
  cursorAtRecord.length = 0;
  getAccountInfo.mockReset();
  getSignaturesForAddress.mockReset();
  getParsedTransactions.mockReset();
  getParsedTransaction.mockReset();
});

describe("fetchParsedTxsTolerant: a failed batch reports no skips", () => {
  const retry = <R>(fn: () => Promise<R>): Promise<R> => fn();
  it("poison found during isolation, then a transient failure: failed, and `skipped` is EMPTY (nothing was accepted as skipped)", async () => {
    const r = await fetchParsedTxsTolerant(
      {
        async getParsedTransactions() { throw V2_ERR; },
        async getParsedTransaction(s: string) {
          if (s === "p") throw V2_ERR;
          if (s === "t") throw T429();
          return { s };
        },
      },
      ["p", "g", "t"],
      retry,
    );
    expect(r.failed).toBe(true);
    expect(r.skipped).toEqual([]);
  });
  it("control: the same batch with a healthy RPC skips the poison and succeeds", async () => {
    const r = await fetchParsedTxsTolerant(
      {
        async getParsedTransactions() { throw V2_ERR; },
        async getParsedTransaction(s: string) { if (s === "p") throw V2_ERR; return { s }; },
      },
      ["p", "g", "t"],
      retry,
    );
    expect(r.failed).toBe(false);
    expect(r.skipped.map((x) => x.signature)).toEqual(["p"]);
  });
});

describe("poll window: skips are recorded only when the window commits", () => {
  it("same batch: poison then a transient failure -> poll 1 records NOTHING and holds the cursor; poll 2 (RPC healthy) records the poison once, before the cursor advances", async () => {
    const p = sig("P"), g = sig("G"), t = sig("T");
    wire([p, g, t], { poison: new Set([p]), transient: new Set([t]) });
    const idx: any = new TradeIndexerPolling();
    expect(await poll(idx)).toBeUndefined();
    expect(recordSkipped).not.toHaveBeenCalled();

    wire([p, g, t], { poison: new Set([p]) }); // RPC recovers; p is still unreadable
    expect(await poll(idx)).toBe(t);
    expect(recordedSigs()).toEqual([p]);
    expect(cursorAtRecord).toEqual([undefined]); // recorded while the cursor still sat before p
  });

  it("later batch fails: a poison skipped in batch 1 is NOT recorded while batch 2 holds the cursor; it is recorded once by the poll that commits", async () => {
    const batch1 = [sig("P"), ...Array.from({ length: 9 }, (_, i) => sig(`A${i}`))]; // TX_BATCH_SIZE = 10
    const late = sig("Z");
    const window = [...batch1, late];
    wire(window, { poison: new Set([batch1[0]]), batchFail: new Set([late]) });
    const idx: any = new TradeIndexerPolling();
    expect(await poll(idx)).toBeUndefined();
    expect(await poll(idx)).toBeUndefined(); // still failing: held again, still nothing recorded
    expect(recordSkipped).not.toHaveBeenCalled();

    wire(window, { poison: new Set([batch1[0]]) });
    expect(await poll(idx)).toBe(late);
    expect(recordedSigs()).toEqual([batch1[0]]);
    expect(cursorAtRecord).toEqual([undefined]);
  });

  it("mass-skip hold records nothing (control: already true, must stay true)", async () => {
    const p1 = sig("P1"), p2 = sig("P2");
    wire([p1, p2], { poison: new Set([p1, p2]) });
    const idx: any = new TradeIndexerPolling();
    expect(await poll(idx)).toBeUndefined();
    expect(recordSkipped).not.toHaveBeenCalled();
  });

  it("control: a window that commits with a poison pill records it exactly once, before the cursor advances", async () => {
    const p = sig("P"), g = sig("G");
    wire([p, g], { poison: new Set([p]) });
    const idx: any = new TradeIndexerPolling();
    expect(await poll(idx)).toBe(g);
    expect(recordedSigs()).toEqual([p]);
    expect(cursorAtRecord).toEqual([undefined]);
  });
});

describe("poll window: records made while processing a transaction follow the same rule", () => {
  const PROG = PROGRAM;
  const pk = (s: string) => new PublicKey(s);
  const fx = (n: string) => JSON.parse(readFileSync(new URL(`./fixtures/tradecpi/${n}.json`, import.meta.url), "utf8"));
  function asWeb3(f: any) {
    const tx = f.tx;
    return {
      slot: tx.slot, blockTime: tx.blockTime,
      meta: { err: null, logMessages: [], innerInstructions: tx.meta.innerInstructions.map((g: any) => ({ index: g.index, instructions: g.instructions.map((i: any) => ({ ...i, programId: pk(i.programId), accounts: (i.accounts ?? []).map(pk) })) })) },
      transaction: { message: { instructions: tx.transaction.message.instructions.map((i: any) => (i.parsed ? i : { ...i, programId: pk(i.programId), accounts: (i.accounts ?? []).map(pk) })) } },
    };
  }

  it("matcher-context hold (CtxReadRetry): a poison skipped earlier in the window is not recorded on the held poll; recorded once on the poll that commits", async () => {
    const f = fx("clipFull");
    const slab = f.tx.transaction.message.instructions.find((i: any) => i.programId === PROG && i.data.length > 100).accounts[1] as string;
    const p = sig("P");
    const txFor = (s: string) => (s === f.sig ? asWeb3(f) : undefined);
    wire([p, f.sig], { poison: new Set([p]), txFor });
    getAccountInfo.mockRejectedValue(new Error("429"));
    const idx: any = new TradeIndexerPolling();
    expect(await poll(idx, slab)).toBeUndefined();
    expect(recordSkipped).not.toHaveBeenCalled();

    expect(await poll(idx, slab)).toBe(f.sig); // the retry falls back to the request size and the window commits
    expect(recordedSigs()).toEqual([p]);
    expect(cursorAtRecord).toEqual([undefined]);
  });

  it("strict mode: an unverified TradeCpi in batch 1 is not recorded while batch 2 holds the cursor; recorded once when the window commits", async () => {
    process.env.TRADECPI_UNVERIFIED_SIZE = "skip";
    try {
      const f = fx("issue213Partial");
      const slab = f.tx.transaction.message.instructions.find((i: any) => i.programId === PROG && i.data.length > 100).accounts[1] as string;
      getAccountInfo.mockResolvedValue(null);
      const batch1 = [f.sig as string, ...Array.from({ length: 9 }, (_, i) => sig(`A${i}`))];
      const late = sig("Z");
      const window = [...batch1, late];
      const txFor = (s: string) => (s === f.sig ? asWeb3(f) : undefined);
      wire(window, { batchFail: new Set([late]), txFor });
      const idx: any = new TradeIndexerPolling();
      expect(await poll(idx, slab)).toBeUndefined();
      expect(recordSkipped).not.toHaveBeenCalled();

      wire(window, { txFor });
      expect(await poll(idx, slab)).toBe(late);
      expect(recordedSigs()).toEqual([f.sig]);
      expect(cursorAtRecord).toEqual([undefined]);
    } finally {
      delete process.env.TRADECPI_UNVERIFIED_SIZE;
    }
  });
});
