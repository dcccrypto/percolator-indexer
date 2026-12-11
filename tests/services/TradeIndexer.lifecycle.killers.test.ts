/**
 * TradeIndexerPolling lifecycle killers: scheduling, liveness and re-entry behaviour that
 * TradeIndexer.lifecycle.test.ts does not pin (no other TradeIndexer spec reads loopLiveness).
 *  - poll/backfill beat tradePoll only for a market whose reads succeeded (false-green /health guard)
 *  - start registers tradePoll with staleBudgetMs(interval), stop unregisters it and clears the interval
 *  - a pass that throws still clears pollInFlight (otherwise ingestion stalls for good)
 *  - INDEXER_STARTUP_BACKFILL_ENABLED=false really disables the backfill
 * Fake clocks only: loopLiveness captures the real Date.now at import, so fake timers never age it;
 * the tests spy on beat() instead of reading snapshot().ok.
 * Mock harness mirrors TradeIndexer.lifecycle.test.ts.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { Keypair } from "@solana/web3.js";

// TradeIndexer reads these once at import; pin them so a shell-exported value cannot change the schedule below.
// Deliberate direct writes (vi.stubEnv cannot run in vi.hoisted); vitest isolates each file, and K04 overrides
// the backfill flag with vi.stubEnv + a module reset.
vi.hoisted(() => {
  process.env.TRADE_POLL_INTERVAL_MS = "300000";
  process.env.INDEXER_STARTUP_BACKFILL_ENABLED = "true";
});
const captureSpy = vi.hoisted(() => vi.fn());
const markets = vi.hoisted(() => ({ rows: [] as any[], fail: null as Error | null }));
const blocked = vi.hoisted(() => new Set<string>());

type Sig = { signature: string; err: unknown };
const sigLists = new Map<string, Sig[]>();
const failSigsFor = new Set<string>();
const minimalTx = (sig: string) => ({ slot: 1, blockTime: 1, meta: { err: null, logMessages: [], innerInstructions: [] }, transaction: { signatures: [sig], message: { accountKeys: [], instructions: [] } } });
const connection = {
  getSignaturesForAddress: vi.fn(async (pk: { toBase58(): string }) => {
    if (failSigsFor.has(pk.toBase58())) throw new Error("rpc down");
    return sigLists.get(pk.toBase58()) ?? [];
  }),
  getParsedTransactions: vi.fn(async (sigs: string[]) => sigs.map(minimalTx)),
  getParsedTransaction: vi.fn(async (sig: string) => minimalTx(sig)),
  getAccountInfo: vi.fn(async () => null),
};

vi.mock("@percolatorct/shared", async () => {
  const actual = await (await import("../helpers/lightShared.js")).lightSharedBase();
  const noop = () => undefined;
  return {
    ...actual,
    config: { ...actual.config, allProgramIds: ["5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe"] },
    getConnection: () => connection,
    withRetry: async (fn: () => Promise<unknown>) => fn(),
    createLogger: () => ({ info: noop, warn: noop, error: noop, debug: noop }),
    captureException: captureSpy,
    eventBus: { on: noop, off: noop, publish: noop },
  };
});
vi.mock("../../src/db/marketRows.js", () => ({
  getMarketRowsCached: vi.fn(async () => { if (markets.fail) throw markets.fail; return markets.rows; }),
}));
vi.mock("../../src/blocklist.js", () => ({ isBlockedSlab: (s: string) => blocked.has(s) }));
vi.mock("../../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: vi.fn(async () => undefined), assertSkippedSignatureSinkReady: vi.fn() }));
vi.mock("../../src/db/insertTradeRow.js", () => {
  const insertTradeRow = vi.fn(async () => true);
  const insertTradeRows = vi.fn(async (rows: unknown[]) => rows);
  const tradeKey = (r: { tx_signature: string | null; asset_index: number; leg_index: number }) => `${r.tx_signature ?? ""}|${r.asset_index}|${r.leg_index}`;
  return { insertTradeRow, insertTradeRows, tradeKey };
});
vi.mock("../../src/db/storedLegs.js", async (orig) => ({
  ...(await orig<typeof import("../../src/db/storedLegs.js")>()),
  fetchStoredLegs: vi.fn(async () => []),
  fetchStoredLegsMany: vi.fn(async () => null),
}));
vi.mock("../../src/db/tradeCursor.js", () => ({
  loadTradeCursors: vi.fn(async () => new Map()),
  saveTradeCursor: vi.fn(async () => undefined),
}));

import { TradeIndexerPolling } from "../../src/services/TradeIndexer.js";
import { loopLiveness, staleBudgetMs } from "../../src/lib/loopLiveness.js";
import { getMarketRowsCached } from "../../src/db/marketRows.js";

const slabA = Keypair.generate().publicKey.toBase58();
const slabB = Keypair.generate().publicKey.toBase58();
const mk = (): any => { const i: any = new TradeIndexerPolling(); i._running = true; return i; };

beforeEach(() => {
  vi.clearAllMocks();
  markets.rows = []; markets.fail = null;
  blocked.clear(); sigLists.clear(); failSigsFor.clear();
});

const INTERVAL = 5 * 60_000;
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  loopLiveness.unregister("tradePoll");
  vi.unstubAllEnvs();
});

describe("K-start: scheduling", () => {
  it("K01 startup backfill fires at 5 s, not before (S04)", async () => {
    vi.useFakeTimers();
    const idx: any = new TradeIndexerPolling();
    vi.spyOn(idx, "pollAllMarkets").mockResolvedValue(undefined);
    const bf = vi.spyOn(idx, "backfill").mockResolvedValue(undefined);
    idx.start();
    await vi.advanceTimersByTimeAsync(4_999);
    expect(bf).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);
    expect(bf).toHaveBeenCalledTimes(1);
    idx.stop();
  });

  it("K02 the poll re-arms: one pass per interval, three intervals = three passes (S08)", async () => {
    vi.useFakeTimers();
    const idx: any = new TradeIndexerPolling();
    const poll = vi.spyOn(idx, "pollAllMarkets").mockResolvedValue(undefined);
    vi.spyOn(idx, "backfill").mockResolvedValue(undefined);
    idx.start();
    await vi.advanceTimersByTimeAsync(3 * INTERVAL);
    expect(poll).toHaveBeenCalledTimes(3);
    idx.stop();
  });

  it("K03 after stop no timer fires again (T02)", async () => {
    vi.useFakeTimers();
    const idx: any = new TradeIndexerPolling();
    const poll = vi.spyOn(idx, "pollAllMarkets").mockResolvedValue(undefined);
    vi.spyOn(idx, "backfill").mockResolvedValue(undefined);
    idx.start();
    await vi.advanceTimersByTimeAsync(INTERVAL);
    idx.stop();
    expect(vi.getTimerCount()).toBe(0);
    await vi.advanceTimersByTimeAsync(3 * INTERVAL);
    expect(poll).toHaveBeenCalledTimes(1);
  });

  it("K04 INDEXER_STARTUP_BACKFILL_ENABLED=false: no backfill timer and the poll never re-triggers one (S06/S07)", async () => {
    vi.useFakeTimers();
    vi.stubEnv("INDEXER_STARTUP_BACKFILL_ENABLED", "false");
    vi.resetModules();
    const { TradeIndexerPolling: Fresh } = await import("../../src/services/TradeIndexer.js");
    const idx: any = new Fresh();
    const run = vi.spyOn(idx, "runBackfill").mockResolvedValue(undefined);
    vi.spyOn(idx, "indexTradesForSlab").mockResolvedValue(true);
    idx.start();
    expect(idx.hasBackfilled).toBe(true);
    await vi.advanceTimersByTimeAsync(2 * INTERVAL);
    expect(run).not.toHaveBeenCalled();
    idx.stop();
  });
});

describe("K-liveness: register / unregister / beats", () => {
  it("K05 start registers tradePoll with staleBudgetMs(interval); stop unregisters it (S10/S11/T04)", () => {
    vi.useFakeTimers(); // start() arms a 5 s backfill timer that stop() cannot clear
    const idx: any = new TradeIndexerPolling();
    vi.spyOn(idx, "backfill").mockResolvedValue(undefined);
    idx.start();
    const s = loopLiveness.snapshot().tradePoll;
    expect(s).toBeDefined();
    expect(s.staleAfterMs).toBe(staleBudgetMs(INTERVAL));
    idx.stop();
    expect(loopLiveness.snapshot().tradePoll).toBeUndefined();
  });

  it("K06 poll: a market whose reads failed (false) or threw is not progress; a good one is (O05/O06/P03)", async () => {
    markets.rows = [{ slab_address: slabA }, { slab_address: slabB }];
    const idx = mk(); idx.hasBackfilled = true;
    const beat = vi.spyOn(loopLiveness, "beat");
    const scan = vi.spyOn(idx, "indexTradesForSlab");
    scan.mockImplementation(async (s: string) => { if (s === slabA) throw new Error("x"); return false; });
    await idx.pollAllMarkets();
    expect(beat).not.toHaveBeenCalled();
    scan.mockResolvedValue(true);
    await idx.pollAllMarkets();
    expect(beat).toHaveBeenCalledTimes(2);
  });

  it("K07 poll: an empty pass is healthy (O04)", async () => {
    const idx = mk(); idx.hasBackfilled = true;
    const beat = vi.spyOn(loopLiveness, "beat");
    await idx.pollAllMarketsOnce();
    expect(beat).toHaveBeenCalledWith("tradePoll");
  });

  it("K08 backfill: beats only for a market whose reads succeeded (R10/R11)", async () => {
    markets.rows = [{ slab_address: slabA }, { slab_address: slabB }];
    const idx = mk();
    const beat = vi.spyOn(loopLiveness, "beat");
    vi.spyOn(idx, "indexTradesForSlab").mockImplementation(async (s: string) => s === slabB);
    await idx.backfill();
    expect(beat).toHaveBeenCalledTimes(1);
  });

  it("K09 end to end: every read failing for 3 intervals never beats tradePoll (false-green guard)", async () => {
    // loopLiveness keeps the real Date.now captured at import, so fake timers cannot age it: assert on beat() instead.
    vi.useFakeTimers();
    markets.rows = [{ slab_address: slabA }];
    failSigsFor.add(slabA);
    const idx: any = new TradeIndexerPolling();
    idx.hasBackfilled = true;
    const beat = vi.spyOn(loopLiveness, "beat");
    idx.start();
    await vi.advanceTimersByTimeAsync(3 * INTERVAL + 1_000);
    expect(connection.getSignaturesForAddress.mock.calls.length).toBeGreaterThanOrEqual(3);
    expect(beat).not.toHaveBeenCalled();
    idx.stop();
  });
});

describe("K-reentry: await order and throw re-arm", () => {
  it("K10 a pass that throws still clears pollInFlight, and the next tick runs (P01)", async () => {
    const idx = mk();
    const once = vi.spyOn(idx, "pollAllMarketsOnce").mockRejectedValueOnce(new Error("unexpected")).mockResolvedValue(undefined);
    await expect(idx.pollAllMarkets()).rejects.toThrow("unexpected");
    expect(idx.pollInFlight).toBe(false);
    await idx.pollAllMarkets();
    expect(once).toHaveBeenCalledTimes(2);
  });

  it("K11 a tick during a running pass is skipped (pollInFlight held until the pass ends) (P02)", async () => {
    const idx = mk();
    let release!: () => void;
    const once = vi.spyOn(idx, "pollAllMarketsOnce").mockImplementation(() => new Promise<void>((r) => { release = r; }));
    const first = idx.pollAllMarkets();
    await Promise.resolve();
    expect(idx.pollInFlight).toBe(true);
    await idx.pollAllMarkets();
    expect(once).toHaveBeenCalledTimes(1);
    release(); await first;
    expect(idx.pollInFlight).toBe(false);
  });

  it("K12 the poll waits for the re-triggered backfill before reading markets (O01/B05)", async () => {
    markets.rows = [{ slab_address: slabA }];
    const idx = mk();
    let release!: () => void;
    vi.spyOn(idx, "runBackfill").mockImplementation(() => new Promise<void>((r) => { release = r; }));
    const scan = vi.spyOn(idx, "indexTradesForSlab").mockResolvedValue(true);
    const pass = idx.pollAllMarketsOnce();
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(getMarketRowsCached).not.toHaveBeenCalled();
    expect(scan).not.toHaveBeenCalled();
    release(); await pass;
    expect(scan).toHaveBeenCalledTimes(1);
  });

  it("K13 backfill() resolves only when the run does (B05)", async () => {
    const idx = mk();
    let release!: () => void; let done = false;
    vi.spyOn(idx, "runBackfill").mockImplementation(() => new Promise<void>((r) => { release = r; }));
    const p = idx.backfill().then(() => { done = true; });
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(done).toBe(false);
    release(); await p;
    expect(done).toBe(true);
  });
});
