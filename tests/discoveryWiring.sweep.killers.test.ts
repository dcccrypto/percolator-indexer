// J-20261201-IDX-FOLLOW-DISCOVERYSWEEPWIRINGPINS (follow-up to the J-20261122 discoveryWiring mutation pass).
// startDiscovery is the only thing that turns "discovery found a new market" into "its markets row is written
// now" (#223). If that hook is dropped, a new market's row (the FK every trade needs) waits for the next 60 s
// StatsCollector sweep and nothing logs it. The base tests stub MarketDiscovery, so a hook that is registered and then
// unsubscribed right away still passes them. These tests use the REAL MarketDiscovery listener list, start()
// retry loop and light timer, driven by fake timers. Only the RPC scans (_doDiscover, discoverV17Markets) and
// the shared logger are stubbed.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { readFileSync } from "node:fs";
import { PublicKey } from "@solana/web3.js";

const PROG = "6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM";
const h = vi.hoisted(() => ({
  log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
  lightFound: [] as unknown[],
}));

vi.mock("@percolatorct/shared", () => ({
  config: { allProgramIds: ["6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM"] },
  createLogger: vi.fn(() => h.log),
  captureException: vi.fn(),
  sendCriticalAlert: vi.fn(),
  getConnection: vi.fn(() => ({})),
  getPrimaryConnection: vi.fn(() => ({})),
  getFallbackConnection: vi.fn(() => ({})),
}));
vi.mock("../src/v17/discovery.js", () => ({
  discoverV17Markets: vi.fn(async () => h.lightFound),
}));

import { MarketDiscovery } from "../src/services/MarketDiscovery.js";
import { startDiscovery } from "../src/services/discoveryWiring.js";

type Mkt = { slabAddress: PublicKey; programId: PublicKey };
const mkt = (): Mkt => ({ slabAddress: PublicKey.unique(), programId: new PublicKey(PROG) });
const STATS_SWEEP_MS = 60_000; // StatsCollector's default registration sweep: the slow path R02 falls back to

/** A real MarketDiscovery whose full pass returns `full` and records it in the map, as _doDiscover does. */
function realDiscovery(full: Mkt[]): MarketDiscovery {
  const d = new MarketDiscovery();
  const priv = d as unknown as { _doDiscover: () => Promise<Mkt[]>; markets: Map<string, { market: Mkt }> };
  priv._doDiscover = async () => {
    priv.markets = new Map(full.map((m) => [m.slabAddress.toBase58(), { market: m }]));
    return full;
  };
  return d;
}

let d: MarketDiscovery | undefined;
beforeEach(() => {
  vi.useFakeTimers();
  vi.clearAllMocks();
  h.lightFound = [];
  delete process.env.MARKETS_FILTER;
});
afterEach(() => {
  d?.stop();
  d = undefined;
  vi.useRealTimers();
});

describe("startDiscovery against the real MarketDiscovery, fake timers", () => {
  it("a market found by the boot pass and one found by the 60 s light pass are both registered at once, not on the next stats sweep", async () => {
    // Kills R02 (listener unsubscribed right after it is added), also R01/R03.
    const a = mkt();
    d = realDiscovery([a]);
    const registrar = { registerNewMarkets: vi.fn(async () => {}) };
    await startDiscovery(d, registrar, {}); // defaults: full 300 s, light 60 s
    await vi.advanceTimersByTimeAsync(0); // drain notifyDiscovered's microtask
    expect(registrar.registerNewMarkets).toHaveBeenCalledTimes(1); // boot pass: `a` was new

    // A market is created on chain; the light pass (60 s) picks it up and must register it in the same tick.
    const b = mkt();
    h.lightFound = [a, b];
    const t0 = Date.now();
    await vi.advanceTimersByTimeAsync(60_000);
    expect(registrar.registerNewMarkets).toHaveBeenCalledTimes(2);
    expect(Date.now() - t0).toBeLessThanOrEqual(60_000);
    expect(d.getMarkets().has(b.slabAddress.toBase58())).toBe(true);

    // Nothing new on the next light pass: no extra registration (the registration pass reads the whole table).
    await vi.advanceTimersByTimeAsync(STATS_SWEEP_MS);
    expect(registrar.registerNewMarkets).toHaveBeenCalledTimes(2);
  });

  it("startDiscovery stays pending through start()'s whole 5+15+30+60 s retry backoff when boot finds 0 markets", async () => {
    // Kills A01 (void start) and A02 (start().catch(() => {})): index.ts would start the stats sweep and the
    // pollers before the first discovery pass settled.
    d = realDiscovery([]);
    let settled = false;
    const p = startDiscovery(d, { registerNewMarkets: async () => {} }, {}).then(() => { settled = true; });
    await vi.advanceTimersByTimeAsync(0);
    expect(settled).toBe(false);
    await vi.advanceTimersByTimeAsync(5_000 + 15_000 + 30_000 + 60_000 - 1);
    expect(settled).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    await p;
    expect(settled).toBe(true);
  });

  it("a start() rejection propagates out of startDiscovery", async () => {
    // Kills A02 (swallowed rejection).
    const failing = { onDiscovered: vi.fn(() => () => {}), start: vi.fn(async () => { throw new Error("boot RPC dead"); }) };
    await expect(startDiscovery(failing, { registerNewMarkets: async () => {} }, {})).rejects.toThrow("boot RPC dead");
  });

  it("a registration failure reaches MarketDiscovery's 'onDiscovered listener failed' warn", async () => {
    // Kills R04 (listener drops the promise: the rejection escapes notifyDiscovered's catch, no warn) and R05
    // (listener swallows it: a failing registration is silent and the market waits for the sweep).
    d = realDiscovery([mkt()]);
    const registrar = { registerNewMarkets: vi.fn(async () => { throw new Error("db down"); }) };
    await startDiscovery(d, registrar, {});
    await vi.advanceTimersByTimeAsync(0);
    expect(registrar.registerNewMarkets).toHaveBeenCalledTimes(1);
    expect(h.log.warn).toHaveBeenCalledWith("onDiscovered listener failed", { error: "db down" });
  });

  it("src/index.ts awaits startDiscovery unconditionally, with no swallow", () => {
    // Kills X01 (no await), X02 (call guarded off), X03 (.catch(() => {})). Static: index.ts runs the whole
    // indexer at import.
    const src = readFileSync(new URL("../src/index.ts", import.meta.url), "utf8");
    expect(src).toMatch(/^ {2}await startDiscovery\(discovery, statsCollector, process\.env\);$/m);
  });
});
