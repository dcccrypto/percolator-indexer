/**
 * A v17 market that was auto-closed must be re-enabled once it is funded.
 *
 * The re-enable check once read `DiscoveredMarket.engine`, which the SDK documents as
 * "Absent (undefined) for v17 market group accounts — use configV17 instead". So `vault` came out 0 for every
 * v17 market and a market the sweep had auto-closed could never come back: a launch that stalls between
 * InitMarket and its funding step is closed (correctly), the creator then funds it, and it stays hidden from
 * the API and the UI forever. The indexer's own discovery now stubs `engine` (header vault, numUsedAccounts 0),
 * so reading it would still keep every portfolio-only market closed (7 on devnet at slot 532.8M).
 *
 * This file used to test a local copy of the predicate, so a regression in the real path still passed. It now
 * drives the real StatsCollector.collect() re-enable pass (src/services/StatsCollector.ts, the excluded-market
 * block) on SDK-table-stamped v2.2 / v2.1 accounts. The discovery entry deliberately disagrees with the chain
 * (engine undefined, or a stub saying the opposite), so only a read from the slab passes. Fakes: DB recorder
 * and the RPC connection (returns the stamped accounts).
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import { PublicKey } from "@solana/web3.js";
import { LAYOUT_V21, LAYOUT_V22, type LayoutTable } from "@percolatorct/sdk";
import { buildMarket } from "./helpers/v22Fixtures.js";

const h = vi.hoisted(() => ({
  accounts: new Map<string, Uint8Array>(),
  updates: [] as Array<{ patch: Record<string, unknown>; slabs: string[] }>,
}));

vi.mock("@percolatorct/shared", () => {
  const supabase = {
    from: () => {
      let w: { patch: Record<string, unknown>; slabs: string[] } | null = null;
      const c: any = {};
      for (const m of ["select", "eq", "neq", "is", "not", "limit"]) c[m] = () => c;
      c.update = (patch: Record<string, unknown>) => ((w = { patch, slabs: [] }), h.updates.push(w), c);
      c.in = (_k: string, list: string[]) => (w?.slabs.push(...list), c);
      c.then = (res: any, rej: any) => Promise.resolve(w ? { error: null } : { data: [], error: null }).then(res, rej);
      return c;
    },
  };
  const connection = {
    getMultipleAccountsInfo: async (keys: Array<{ toBase58(): string }>) =>
      keys.map((k) => {
        const data = h.accounts.get(k.toBase58());
        return data ? { data: Buffer.from(data) } : null;
      }),
  };
  const logger = { info: () => {}, warn: () => {}, error: () => {}, debug: () => {} };
  return {
    config: {},
    getConnection: () => connection,
    getSupabase: () => supabase,
    getNetwork: () => "devnet",
    withRetry: (fn: () => Promise<unknown>) => fn(),
    createLogger: () => logger,
    captureException: () => {},
    addBreadcrumb: () => {},
  };
});

const { StatsCollector } = await import("../src/services/StatsCollector.js");

let slabSeq = 0;
type Engine = { vault: bigint; numUsedAccounts: number } | undefined;

/** A market on chain with this vault / materialized_portfolio_count, and what discovery claims about it. */
function market(layout: LayoutTable, vault: bigint, materialized: bigint, discoveredEngine: Engine) {
  // Deterministic unique key: Keypair.generate() pays a ~0.4 s first-call ed25519 init that dominated the file.
  const slab = new PublicKey(Uint8Array.from({ length: 32 }, (_, i) => (i === 0 ? ++slabSeq : 7))).toBase58();
  h.accounts.set(slab, buildMarket(layout, { vault, materialized }));
  return { slab, discovered: { market: { engine: discoveredEngine } as never } };
}

/** Every market is an indexer_excluded row back in discovery, so the re-enable pass decides. Returns revived slabs. */
async function reenable(ms: Array<ReturnType<typeof market>>): Promise<{ revived: string[]; closedSlabs: Set<string> }> {
  const markets = new Map(ms.map((m) => [m.slab, m.discovered]));
  const sc: any = new StatsCollector({ getMarkets: () => markets });
  sc._running = true;
  sc.syncMarkets = async () => ms.map((m) => ({ slab_address: m.slab, indexer_excluded: true, keeper_status: null }));
  for (const m of ms) sc.closedSlabs.add(m.slab);
  await sc.collect();
  const revived = h.updates.filter((u) => u.patch.indexer_excluded === false).flatMap((u) => u.slabs);
  return { revived, closedSlabs: sc.closedSlabs };
}

beforeEach(() => {
  h.accounts.clear();
  h.updates.length = 0;
});

describe.each([
  ["v2.2", LAYOUT_V22],
  ["v2.1", LAYOUT_V21],
])("auto-close re-enable reads the %s slab, not DiscoveredMarket.engine", (_name, layout) => {
  it("re-enables a funded market whose discovery entry has no engine (the case that stayed hidden)", async () => {
    // Observed on-chain after the creator's retry succeeded: 1200 Sim-USDC.
    const funded = market(layout, 1_200_000_000n, 0n, undefined);
    const { revived, closedSlabs } = await reenable([funded]);
    expect(revived).toEqual([funded.slab]);
    expect(closedSlabs.has(funded.slab)).toBe(false); // the sweep may close it again later
    expect(h.updates.find((u) => u.patch.indexer_excluded === false)?.patch).toEqual({ indexer_excluded: false, status: "active" });
  });

  it("re-enables on portfolios alone when the discovery stub says 0 accounts", async () => {
    // Devnet 3vW8VARn... (v2.2): vault 340,000, 4 portfolios; the discovery stub always has numUsedAccounts 0.
    const withAccounts = market(layout, 340_000n, 4n, { vault: 340_000n, numUsedAccounts: 0 });
    const onePortfolio = market(layout, 0n, 1n, { vault: 0n, numUsedAccounts: 0 }); // devnet 4UwWLQWG... (v2.1)
    expect((await reenable([withAccounts, onePortfolio])).revived).toEqual([withAccounts.slab, onePortfolio.slab]);
  });

  it("keeps a market closed when the chain is dust, whatever discovery claims", async () => {
    const seed = market(layout, 1_000_000n, 0n, { vault: 5_000_000_000n, numUsedAccounts: 3 }); // creation-seed boundary
    const empty = market(layout, 0n, 0n, { vault: 5_000_000_000n, numUsedAccounts: 3 });
    const funded = market(layout, 1_000_001n, 0n, undefined);
    expect((await reenable([seed, empty, funded])).revived).toEqual([funded.slab]);
  });
});
