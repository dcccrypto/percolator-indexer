/**
 * RPC-fault cursor killers for TradeIndexerPolling.indexTradesForSlab (J-20261201-IDX-FOLLOW-RPCFAULTCURSORKILLERS,
 * from the mutation report IDX-REPORT-RPCFAULTLOSSMUT on f1844f2). Each test pins one fault branch that
 * TradeIndexer.rpcFaultLoss.test.ts and the other TradeIndexer*.test.ts files left open:
 *  - K02: a window whose readable part is all errored signatures still waits for the EMPTY-PAGE-1 confirmation
 *    (committing at once skips every older signature for good).
 *  - K03: on a slab's first window (no cursor) a failed batch keeps the write-hold anchor, so the anchor signature
 *    is still read once the RPC recovers (clearing it skips that signature for good).
 *  - K05: the mass-skip breaker holds the cursor and records nothing.
 *  - K06/K07: a transient RPC error (also one that echoes a -32015 version text) holds; it is never skipped as
 *    poison, read as a not-found null, or fanned out per signature.
 *  - K08..K11: the null-tx hold: a read hold returns true, records an over-bound signature once, counts only
 *    consecutive null polls and processes nothing newer than the held signature.
 * Fakes mirror TradeIndexer.rpcFaultLoss.test.ts plus a cut first page (`firstPageCut`), a falsely empty `before`
 * page (`falseEmptyBefore`) and a per-signature getParsedTransaction (`gpt1`) for the fan-out path of
 * fetchParsedTxsTolerant.
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import { signedAs } from "../helpers/signedTx.js";

// TradeIndexer reads these once at import; pin the values the windows below are built around
// (first window = newest 50, batches of 10, 2 batch retries, tx cache on). vitest isolates each file.
vi.hoisted(() => {
  process.env.TRADE_MAX_SIGNATURES = "50";
  process.env.TRADE_MAX_SIGNATURE_PAGES = "20";
  process.env.INDEXER_TX_BATCH_SIZE = "10";
  process.env.INDEXER_TX_FETCH_RETRIES = "2";
  process.env.INDEXER_TX_CACHE_DISABLED = "false";
});

type Sig = { signature: string; err: unknown; slot: number };
let chain: Sig[] = []; // newest-first, like the RPC
let nullFor = new Set<string>(); // getParsedTransactions answers null for these
let firstPageCut: number | null = null; // the first page of a window is cut to N rows
let falseEmptyBefore = new Set<string>(); // a `before` page anchored on one of these answers []
let gptBatchErr: (() => unknown) | null = null; // getParsedTransactions throws this on every call while set
let gpt1: (sig: string) => unknown = (s) => signedAs(s, tx(Number(s.slice(3))));
let gpt1Calls = 0;

const getSignaturesForAddress = vi.fn(async (_pk: unknown, opts: { limit?: number; before?: string; until?: string } = {}) => {
  if (opts.before && falseEmptyBefore.has(opts.before)) return [];
  let all = chain;
  if (opts.before) { const b = all.findIndex((s) => s.signature === opts.before); all = b >= 0 ? all.slice(b + 1) : []; }
  const cut = opts.until ? all.findIndex((s) => s.signature === opts.until) : -1;
  let page = (cut >= 0 ? all.slice(0, cut) : all).slice(0, opts.limit ?? 1000);
  if (firstPageCut !== null && !opts.before) page = page.slice(0, firstPageCut);
  return page;
});
const tx = (slot: number) => ({ slot, blockTime: 0, meta: { err: null, logMessages: [] }, transaction: { message: { instructions: [], accountKeys: [] } } });
const getParsedTransactions = vi.fn(async (sigs: string[]) => {
  if (gptBatchErr) throw gptBatchErr();
  return sigs.map((s) => (nullFor.has(s) ? null : signedAs(s, tx(Number(s.slice(3))))));
});
const getParsedTransaction = vi.fn(async (sig: string) => { gpt1Calls++; return gpt1(sig); });

vi.mock("@percolatorct/shared", () => ({
  config: { allProgramIds: ["FxfD37s1AZTeWfFQps9Zpebi2dNQ9QSSDtfMKdbsfKrD"] },
  createLogger: () => ({ info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() }),
  getConnection: () => ({ getSignaturesForAddress, getParsedTransactions, getParsedTransaction }),
  eventBus: { on: vi.fn(), off: vi.fn(), publish: vi.fn() },
  decodeBase58: () => null,
  withRetry: async (fn: () => Promise<unknown>, opts: { maxRetries?: number } = {}) => {
    for (let attempt = 0; ; attempt++) {
      try { return await fn(); } catch (err) { if (attempt >= (opts.maxRetries ?? 3)) throw err; }
    }
  },
  captureException: vi.fn(),
}));
vi.mock("../../src/db/insertTradeRow.js", () => ({ insertTradeRow: vi.fn(async () => true) }));
vi.mock("../../src/db/storedLegs.js", async (orig) => ({
  ...(await orig<typeof import("../../src/db/storedLegs.js")>()),
  fetchStoredLegs: async () => [],
  fetchStoredLegsMany: async () => new Map(),
}));
const recordSkippedSignatures = vi.fn(async (_rows: unknown[]) => undefined);
vi.mock("../../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: (rows: unknown[]) => recordSkippedSignatures(rows) }));

import { TradeIndexerPolling } from "../../src/services/TradeIndexer.js";

const SLAB = "FxfD37s1AZTeWfFQps9Zpebi2dNQ9QSSDtfMKdbsfKrD";
const makeChain = (n: number, from = 1): Sig[] => Array.from({ length: n - from + 1 }, (_, i) => ({ signature: `sig${n - i}`, err: null, slot: n - i }));
const range = (a: number, b: number) => Array.from({ length: b - a + 1 }, (_, i) => `sig${a + i}`).sort();
const v32015 = (msg = "Transaction version (2) is not supported by the requesting client.") => Object.assign(new Error(msg), { code: -32015 });

describe("TradeIndexerPolling RPC-fault cursor killers", () => {
  let indexer: any;
  let processed: string[];
  const seen = () => [...new Set(processed)].sort();
  beforeEach(() => {
    recordSkippedSignatures.mockClear();
    nullFor = new Set(); firstPageCut = null; falseEmptyBefore = new Set(); gptBatchErr = null;
    gpt1 = (s) => signedAs(s, tx(Number(s.slice(3))));
    gpt1Calls = 0;
    indexer = new TradeIndexerPolling();
    indexer._running = true;
    processed = [];
    vi.spyOn(indexer, "processTransaction").mockImplementation(async (...a: unknown[]) => { processed.push(a[1] as string); return false; });
  });

  it("K02 an all-errored short window ending on a false empty page does not commit the cursor; later reads write every row", async () => {
    chain = makeChain(60, 0).map((s) => (Number(s.signature.slice(3)) >= 56 ? { ...s, err: { InstructionError: [0, "Custom"] } } : s));
    indexer.lastSignature.set(SLAB, "sig0");
    firstPageCut = 5; falseEmptyBefore = new Set(["sig56"]); // sig60..sig56 (all errored), then a false empty page
    await indexer.indexTradesForSlab(SLAB);
    expect(indexer.lastSignature.get(SLAB)).toBe("sig0"); // commit without windowOk: 'sig60', sig1..sig55 never read
    firstPageCut = null; falseEmptyBefore = new Set();
    for (let p = 0; p < 3 && indexer.lastSignature.get(SLAB) !== "sig60"; p++) await indexer.indexTradesForSlab(SLAB);
    expect(indexer.lastSignature.get(SLAB)).toBe("sig60");
    expect(seen()).toEqual(range(1, 55));
  });

  it("K03 no cursor: the first batch fails two polls running, the anchor (oldest) signature is still written", async () => {
    chain = makeChain(60, 1); // first window = newest 50: sig60..sig11, anchor sig11
    gptBatchErr = () => new Error("503 Service Unavailable");
    expect(await indexer.indexTradesForSlab(SLAB)).toBe(false);
    expect(await indexer.indexTradesForSlab(SLAB)).toBe(false);
    gptBatchErr = null;
    for (let p = 0; p < 3 && indexer.lastSignature.get(SLAB) !== "sig60"; p++) await indexer.indexTradesForSlab(SLAB);
    expect(indexer.lastSignature.get(SLAB)).toBe("sig60");
    expect(seen()).toEqual(range(11, 60)); // hold state cleared on the failed batch: sig11 missing (until=sig11 excludes it)
  });

  it("K05 mass-skip breaker (every signature -32015 on its own read): failed poll, cursor held, nothing recorded for 7 polls", async () => {
    chain = makeChain(5, 0);
    indexer.lastSignature.set(SLAB, "sig0");
    gptBatchErr = () => v32015();
    gpt1 = () => { throw v32015(); };
    for (let p = 1; p <= 7; p++) {
      expect(await indexer.indexTradesForSlab(SLAB)).toBe(false);
      expect(indexer.lastSignature.get(SLAB)).toBe("sig0");
    }
    expect(recordSkippedSignatures).not.toHaveBeenCalled(); // massSkip read as nulls: sig1 recorded at poll 6
  });

  const transient: [string, () => unknown][] = [
    ["plain 503", () => new Error("503 Service Unavailable")],
    // "upstream 429" (not at the start, no "too many requests") so rpcLimiter does not back off in real time;
    // tolerantTxFetch still reads the bare 429 as transient.
    ["429 carrying -32015", () => v32015("upstream 429: Transaction version (2) is not supported")],
    ["503 carrying -32015", () => v32015("503 Service Unavailable: Transaction version (2) is not supported")],
    ["fetch failed (ECONNRESET cause) carrying -32015", () => Object.assign(new TypeError("fetch failed: Transaction version (2) is not supported"), { code: -32015 })],
  ];
  it.each(transient)("K06 fan-out, sig2's own read fails transiently (%s): poll fails, cursor held, nothing skipped for 7 polls", async (_n, make) => {
    chain = makeChain(5, 0);
    indexer.lastSignature.set(SLAB, "sig0");
    gptBatchErr = () => v32015(); // the batch call is version-rejected, so the batch fans out per signature
    gpt1 = (s) => { if (s === "sig2") throw make(); return signedAs(s, tx(Number(s.slice(3)))); };
    for (let p = 1; p <= 7; p++) {
      expect(await indexer.indexTradesForSlab(SLAB)).toBe(false); // read as a null: true (null hold)
      expect(indexer.lastSignature.get(SLAB)).toBe("sig0");
    }
    expect(recordSkippedSignatures).not.toHaveBeenCalled(); // poison: recorded at poll 1; null: at poll 6
    gptBatchErr = null;
    expect(await indexer.indexTradesForSlab(SLAB)).toBe(true);
    expect(seen()).toContain("sig2");
  });

  it("K07 a 503 batch error that echoes a version complaint holds without per-signature calls", async () => {
    chain = makeChain(5, 0);
    indexer.lastSignature.set(SLAB, "sig0");
    gptBatchErr = () => v32015("503 Service Unavailable: Transaction version (2) is not supported");
    expect(await indexer.indexTradesForSlab(SLAB)).toBe(false);
    expect(gpt1Calls).toBe(0); // transient guard dropped: 5 per-signature calls during the outage
    expect(indexer.lastSignature.get(SLAB)).toBe("sig0");
  });

  it("K08 a null-tx hold returns true (the read worked, /health stays green)", async () => {
    chain = makeChain(10, 0);
    indexer.lastSignature.set(SLAB, "sig0");
    nullFor = new Set(["sig4"]);
    expect(await indexer.indexTradesForSlab(SLAB)).toBe(true);
    expect(indexer.lastSignature.get(SLAB)).toBe("sig0");
  });

  it("K09 an over-bound null signature is recorded once while a later null holds the cursor", async () => {
    chain = makeChain(10, 0);
    indexer.lastSignature.set(SLAB, "sig0");
    nullFor = new Set(["sig4", "sig8"]); // sig8 is never reached while sig4 holds (null reads are not cached)
    for (let p = 1; p <= 5; p++) await indexer.indexTradesForSlab(SLAB);
    await indexer.indexTradesForSlab(SLAB); // poll 6: sig4 recorded and passed, sig8 holds (1)
    await indexer.indexTradesForSlab(SLAB); // poll 7: sig4 still null, sig8 holds (2)
    expect(indexer.lastSignature.get(SLAB)).toBe("sig0");
    expect(recordSkippedSignatures).toHaveBeenCalledTimes(1); // re-recorded every over-bound poll: 2
  });

  it("K10 a signature that reads once in between restarts its null count", async () => {
    chain = makeChain(10, 0);
    indexer.lastSignature.set(SLAB, "sig0");
    nullFor = new Set(["sig4", "sig6"]);
    for (let p = 1; p <= 3; p++) await indexer.indexTradesForSlab(SLAB); // sig4: 3 holds
    nullFor = new Set(["sig6"]);
    await indexer.indexTradesForSlab(SLAB); // sig4 read (count reset), sig6 holds
    indexer.txCache.m.clear(); // sig4's 10-min tx cache entry expires (polls are 5 min apart)
    nullFor = new Set(["sig4", "sig6"]);
    for (let p = 1; p <= 3; p++) await indexer.indexTradesForSlab(SLAB); // sig4: 3 holds again (no reset: 4, 5, 6 -> recorded)
    expect(recordSkippedSignatures).not.toHaveBeenCalled();
    expect(indexer.lastSignature.get(SLAB)).toBe("sig0");
  });

  it("K11 a null-tx hold processes nothing newer than the held signature in that poll", async () => {
    chain = makeChain(10, 0);
    indexer.lastSignature.set(SLAB, "sig0");
    nullFor = new Set(["sig4"]);
    await indexer.indexTradesForSlab(SLAB);
    expect(processed).toEqual(["sig1", "sig2", "sig3"]); // `continue` instead of stop: sig5..sig10 ahead of sig4
  });
});
