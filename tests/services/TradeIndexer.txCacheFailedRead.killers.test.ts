/**
 * Shared txCache on the poll path: what it must NOT keep, and the misses-only merge.
 *
 * - The reads of a FAILED fetch are never cached: the retry pass reads every signature fresh, exactly as without the
 *   cache. If they were cached, a version read during a failed pass (here a fork version: slot 5, meta.err set) would
 *   be served to the retry pass (for up to the 10-minute TTL) instead of the canonical transaction, processTransaction
 *   would skip it as errored, and the cursor would commit past that trade for good. (A fork read in a CLEAN pass is
 *   cached too; that exposure is not what these tests pin.)
 * - A prefetch that skipped a poison signature is not "clean": the window batch is fetched in full.
 * - After a clean prefetch that read nulls, the misses-only fetch is merged back in order and keeps its skips.
 * - Entries expire after the TTL.
 *
 * Scripted per-signature fake: each read of a signature consumes the next step of its script
 * ("null" | "poison" | "transient" | {slot, err}); an empty script reads the canonical tx (slot 7, err null).
 * Fake timers are installed before each indexer is built (BoundedTtlMap reads Date.now through a reference taken at
 * construction) and the rate limiter gets a no-op sleep, so nothing waits on a real timer.
 */
import { RpcLimiter } from "../../src/lib/rpcLimiter.js";
import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { PublicKey } from "@solana/web3.js";

type Step = "null" | "poison" | "transient" | { slot: number; err: unknown };
const script = new Map<string, Step[]>();
const fetchedBatches: string[][] = [];
const sigLists = new Map<string, { signature: string; err: null }[]>();

const tx = (sig: string, slot = 7, err: unknown = null) => ({ slot, blockTime: 1, meta: { err, logMessages: [], innerInstructions: [] }, transaction: { signatures: [sig], message: { accountKeys: [], instructions: [] } } });
const versionErr = () => Object.assign(new Error("Transaction version (2) is not supported by the requesting client"), { code: -32015 });
const rateLimited = () => Object.assign(new Error("429 Too Many Requests"), { code: 429 });
const peek = (s: string): Step | undefined => script.get(s)?.[0];
const take = (s: string): Step | undefined => script.get(s)?.shift();
const toTx = (s: string, st: Step | undefined) => (st === "null" ? null : typeof st === "object" ? tx(s, st.slot, st.err) : tx(s));

const connection = {
  // Ignores before/until/limit and returns the whole list on every page: these tests do not cover window paging.
  getSignaturesForAddress: vi.fn(async (pk: { toBase58(): string }) => sigLists.get(pk.toBase58()) ?? []),
  getParsedTransactions: vi.fn(async (sigs: string[]) => {
    fetchedBatches.push([...sigs]);
    // A poison in a batch read fails the whole batch (and wins over a transient); neither consumes a step here.
    if (sigs.some((s) => peek(s) === "poison")) throw versionErr();
    if (sigs.some((s) => peek(s) === "transient")) { sigs.forEach((s) => { if (peek(s) === "transient") take(s); }); throw rateLimited(); }
    return sigs.map((s) => toTx(s, take(s)));
  }),
  getParsedTransaction: vi.fn(async (s: string) => {
    const st = peek(s);
    if (st === "transient") { take(s); throw rateLimited(); }
    if (st === "poison") { take(s); throw versionErr(); }
    return toTx(s, take(s));
  }),
  getAccountInfo: vi.fn(async () => null),
};

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  const noop = () => undefined;
  return {
    ...actual,
    config: { ...actual.config, allProgramIds: ["5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe"] },
    getConnection: () => connection,
    withRetry: (fn: () => Promise<unknown>) => fn(), // one attempt per call: the scripts count reads exactly
    createLogger: () => ({ info: noop, warn: noop, error: noop, debug: noop }),
    captureException: noop,
  };
});
const recordSkipped = vi.fn(async (_rows: { signature: string }[]) => undefined);
vi.mock("../../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: (rows: { signature: string }[]) => recordSkipped(rows), assertSkippedSignatureSinkReady: vi.fn() }));
vi.mock("../../src/db/insertTradeRow.js", () => {
  const insertTradeRow = vi.fn(async (_row?: unknown) => true);
  const insertTradeRows = vi.fn(async (rows: unknown[]) => rows);
  const tradeKey = (r: { tx_signature: string | null; asset_index: number; leg_index: number }) => `${r.tx_signature ?? ""}|${r.asset_index}|${r.leg_index}`;
  return { insertTradeRow, insertTradeRows, tradeKey };
});
vi.mock("../../src/db/storedLegs.js", async (orig) => ({
  ...(await orig<typeof import("../../src/db/storedLegs.js")>()),
  fetchStoredLegs: vi.fn(async () => []),
  fetchStoredLegsMany: vi.fn(async () => null),
}));

import { TradeIndexerPolling } from "../../src/services/TradeIndexer.js";

const TTL = 10 * 60_000;
let seen: { sig: string; own: string; slot: number; err: unknown }[] = [];

/** Built after vi.useFakeTimers (see the header). Records which tx each signature is processed with. */
function newIndexer(): any {
  const idx: any = new TradeIndexerPolling();
  idx.rpcLimiter = new RpcLimiter({ minIntervalMs: 0, baseBackoffMs: 1, maxBackoffMs: 1, maxRateLimitRetries: 1, sleep: async () => undefined });
  idx._running = true;
  const orig = idx.processTransaction.bind(idx);
  idx.processTransaction = (t: any, sig: string, ...rest: unknown[]) => {
    seen.push({ sig, own: t.transaction.signatures[0], slot: t.slot, err: t.meta?.err ?? null });
    return orig(t, sig, ...rest);
  };
  return idx;
}
// Unique, cheap 32-byte slab keys (counter-based, never all-zero): Keypair.generate() does an ed25519 scalar-mult per
// key. The indexer only base58-encodes / decodes the slab, so it need not be on the curve.
let slabSeq = 0;
const slab = () => {
  const b = new Uint8Array(32);
  new DataView(b.buffer).setUint32(0, ++slabSeq);
  b[31] = 0xa5;
  return new PublicKey(b).toBase58();
};
const sig = (n: string) => n.padEnd(64, "1");
const list = (...s: string[]) => s.map((signature) => ({ signature, err: null })); // newest-first, as the RPC lists
const everyTxIsItsOwn = () => expect(seen.filter((x) => x.sig !== x.own)).toEqual([]);

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date("2026-12-01T12:00:00Z"));
  fetchedBatches.length = 0; sigLists.clear(); script.clear(); seen = [];
  recordSkipped.mockClear();
});
afterEach(() => {
  const pendingTimers = vi.getTimerCount();
  vi.useRealTimers();
  expect(pendingTimers).toBe(0); // nothing parked on a timer
});

describe("txCache: reads of a failed fetch are not cached", () => {
  /**
   * Slab A's window [c (cached), s, p, t]: the prefetch of [s, p, t] and the window batch both fail (p poison forces a
   * per-signature read, t is rate limited), but s is read on the way, as a FORK version. The next pass must read s
   * again and process the canonical transaction, not the fork version from the failed pass.
   */
  async function failedPassThenRetry() {
    const idx = newIndexer();
    const [C, A] = [slab(), slab()];
    const [c, s, p, t] = ["C", "S", "P", "T"].map(sig);
    sigLists.set(C, list(c));
    await idx.indexTradesForSlab(C, 100); // c cached, so A's prefetch has a partial miss set and runs
    const fork = { slot: 5, err: { InstructionError: [0, "Custom"] } };
    sigLists.set(A, list(t, p, s, c));
    script.set(s, [fork, fork]); // read once by the prefetch, once by the window batch; canonical afterwards
    script.set(p, ["poison", "poison"]);
    script.set(t, Array(6).fill("transient")); // more than the rate limiter's own 429 retry can use up
    seen = []; fetchedBatches.length = 0;
    const first = await idx.indexTradesForSlab(A, 100);
    const afterFirst = { cursor: idx.lastSignature.get(A), processedS: seen.some((x) => x.sig === s) };
    script.delete(p); script.delete(t); // the RPC recovers; s has no steps left, so it now reads canonical
    seen = []; fetchedBatches.length = 0;
    const second = await idx.indexTradesForSlab(A, 100);
    return { idx, A, s, p, t, first, afterFirst, second };
  }

  it("a fork version read during a failed pass is not served to the next pass: the canonical tx is processed (M06 window batch, M27 prefetch)", async () => {
    const r = await failedPassThenRetry();
    expect(r.first).toBe(false);
    expect(r.afterFirst).toEqual({ cursor: undefined, processedS: false }); // the failed pass held the cursor
    expect(r.second).toBe(true);
    const got = seen.find((x) => x.sig === r.s);
    expect({ slot: got?.slot, err: got?.err ?? null }).toEqual({ slot: 7, err: null });
    expect(r.idx.lastSignature.get(r.A)).toBe(r.t);
    everyTxIsItsOwn();
  });

  it("the retry pass fetches every signature the failed pass read (none came from the cache)", async () => {
    const r = await failedPassThenRetry();
    expect(fetchedBatches[0]).toEqual([r.s, r.p, r.t]);
  });
});

describe("txCache: prefetch cleanliness and the misses-only merge", () => {
  it("a prefetch that skipped a poison is not clean: the window batch is fetched in full, with no misses-only step (M25)", async () => {
    const idx = newIndexer();
    const [A, B] = [slab(), slab()];
    const [a, p, x] = ["A", "P", "X"].map(sig);
    sigLists.set(A, list(a));
    await idx.indexTradesForSlab(A, 100);
    sigLists.set(B, list(x, p, a));
    script.set(p, Array(8).fill("poison"));
    fetchedBatches.length = 0; seen = [];
    expect(await idx.indexTradesForSlab(B, 100)).toBe(true);
    expect(fetchedBatches).toEqual([[p, x], [a, p, x]]);
    expect(recordSkipped).toHaveBeenCalledTimes(1);
    expect(recordSkipped.mock.calls[0][0]).toEqual([expect.objectContaining({ signature: p })]);
    expect(idx.lastSignature.get(B)).toBe(x);
  });

  it("misses left by a clean prefetch (null reads) are fetched misses-only and merged back in order (M23, M33)", async () => {
    const idx = newIndexer();
    const [A, B] = [slab(), slab()];
    const [a, n1, n2] = ["A", "N1", "N2"].map(sig);
    sigLists.set(A, list(a));
    await idx.indexTradesForSlab(A, 100);
    sigLists.set(B, list(n2, n1, a));
    script.set(n1, ["null"]); script.set(n2, ["null"]);
    fetchedBatches.length = 0; seen = [];
    expect(await idx.indexTradesForSlab(B, 100)).toBe(true);
    expect(fetchedBatches).toEqual([[n1, n2], [n1, n2]]); // prefetch (both null: clean, nothing cached), then misses only
    expect(seen.map((x) => x.sig)).toEqual([a, n1, n2]);
    everyTxIsItsOwn();
    expect(idx.lastSignature.get(B)).toBe(n2);
  });

  it("a poison on the misses-only fetch is recorded as skipped and the cursor commits (M21)", async () => {
    const idx = newIndexer();
    const [A, B] = [slab(), slab()];
    const [a, p, m] = ["A", "P", "M"].map(sig);
    sigLists.set(A, list(a));
    await idx.indexTradesForSlab(A, 100);
    sigLists.set(B, list(m, p, a));
    script.set(p, ["null", "poison", "poison"]); script.set(m, ["null"]);
    expect(await idx.indexTradesForSlab(B, 100)).toBe(true);
    expect(recordSkipped).toHaveBeenCalledTimes(1);
    expect(recordSkipped.mock.calls[0][0]).toEqual([expect.objectContaining({ signature: p })]);
    expect(idx.lastSignature.get(B)).toBe(m);
  });
});

describe("txCache: TTL", () => {
  async function servedAfter(stepMs: number) {
    const idx = newIndexer();
    const [A, B] = [slab(), slab()];
    const [a, b] = ["A", "B"].map(sig);
    sigLists.set(A, list(a));
    await idx.indexTradesForSlab(A, 100);
    vi.advanceTimersByTime(stepMs);
    sigLists.set(B, list(b, a));
    fetchedBatches.length = 0;
    await idx.indexTradesForSlab(B, 100);
    return { refetchedA: fetchedBatches.flat().includes(a), cursorB: idx.lastSignature.get(B) === b };
  }

  it("an entry is served at exactly the TTL and refetched 1 ms later (M04)", async () => {
    expect(await servedAfter(TTL)).toEqual({ refetchedA: false, cursorB: true });
    expect(await servedAfter(TTL + 1)).toEqual({ refetchedA: true, cursorB: true });
  });
});
