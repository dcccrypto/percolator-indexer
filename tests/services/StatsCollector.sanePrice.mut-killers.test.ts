/**
 * Mutation killers for StatsCollector's sanePriceE6 (M1 guard) and the market_stats volume
 * row (the volume the app lists per market). Together they kill the hand mutants that survived the
 * existing StatsCollector test files, and pass on the base.
 *
 * - The existing sanePrice test checks the boundary against the exported constant, so
 *   moving the constant (1e12 -> 1e13 or 1e11) went unnoticed. These pin it to the literal
 *   the other price guards use (markPrice.ts, TradeIndexer, webhook: `< 1_000_000_000_000n`).
 * - The existing volume fakes ignore the RPC name/args and the upsert options, so a wrong
 *   network, a wrong rollup function or a wrong conflict target went unnoticed.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';

const h = vi.hoisted(() => {
  const state = {
    rpcCalls: [] as Array<{ fn: string; args: unknown }>,
    rpcResult: { data: [] as unknown, error: null as null | { message: string } },
    selectResult: { data: [] as unknown, error: null as null | { message: string } },
    upserts: [] as Array<{ table: string; payload: unknown; opts: unknown }>,
  };
  return {
    state,
    logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
  };
});

vi.mock('@percolatorct/shared', () => {
  const chain = (table: string) => {
    const c: any = {};
    for (const m of ['select', 'eq', 'is', 'not', 'limit', 'neq', 'in']) c[m] = () => c;
    c.upsert = (payload: unknown, opts: unknown) => {
      h.state.upserts.push({ table, payload, opts });
      return Promise.resolve({ error: null });
    };
    c.then = (res: any, rej: any) => Promise.resolve(h.state.selectResult).then(res, rej);
    return c;
  };
  return {
    createLogger: () => h.logger,
    getConnection: () => ({
      getMultipleAccountsInfo: vi.fn(),
      getAccountInfo: vi.fn(),
      getParsedAccountInfo: vi.fn(async () => ({ value: null })),
      getSignaturesForAddress: vi.fn(),
      getTransaction: vi.fn(),
      rpcEndpoint: 'https://devnet.example',
    }),
    getNetwork: () => 'devnet',
    getSupabase: () => ({
      from: (t: string) => chain(t),
      rpc: vi.fn(async (fn: string, args: unknown) => {
        h.state.rpcCalls.push({ fn, args });
        return h.state.rpcResult;
      }),
    }),
    withRetry: async (fn: any) => fn(),
    addBreadcrumb: vi.fn(),
    captureException: vi.fn(),
  };
});
vi.mock('@percolatorct/sdk', () => ({
  parseEngine: vi.fn(),
  detectDexType: vi.fn(),
  parseDexPool: vi.fn(),
  parseWrapperConfigV17: vi.fn(),
  parseAssetOracleProfileV17: vi.fn(),
  V17_HEADER_LEN: 16,
  V17_ASSET_ORACLE_PROFILE_LEN: 400,
}));
vi.mock('../../src/db/marketRows.js', () => ({ getMarketRows: vi.fn() }));
vi.mock('../../src/db/insertMarketRow.js', () => ({ insertMarketRow: vi.fn(), updateAutoMarketMetadata: vi.fn() }));
vi.mock('../../src/db/autoMarketFields.js', () => ({
  findSlabCreation: vi.fn(), resolveAutoMarketFields: vi.fn(), v17InitialMarginBps: vi.fn(),
}));
vi.mock('../../src/services/tokenMetadata.js', () => ({
  fetchDasTokenMetadata: vi.fn(),
  placeholderIdentity: (s: string) => ({ symbol: 'UNKNOWN', name: `Unnamed ${s.slice(0, 4)}` }),
}));
vi.mock('../../src/services/dexscreener.js', () => ({
  resolveIdentitiesByCa: vi.fn(async () => new Map()),
  chunkForDexScreener: <T>(items: T[]) => [items],
}));
vi.mock('../../src/layout/resolve.js', () => ({
  hasWrapperMagic: () => false,
  isMarketResolved: () => false,
  readMarketGroupFields: vi.fn(),
  reportUnknownLayout: vi.fn(),
}));
// A non-default network, so a hardcoded "devnet" or a switch to shared getNetwork() fails too.
vi.mock('../../src/network.js', () => ({ CURRENT_NETWORK: 'testnet' }));
vi.mock('../../src/layout/marketVersions.js', () => ({ noteMarketLayout: vi.fn() }));
vi.mock('../../src/blocklist.js', () => ({ isBlockedSlab: () => false, setDbRetiredSlabs: vi.fn() }));

import { StatsCollector, sanePriceE6, MAX_SANE_PRICE_E6 } from '../../src/services/StatsCollector.js';

function make() {
  const sc = new StatsCollector({ getMarkets: () => new Map() } as any) as any;
  sc._running = true;
  return sc;
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.clearAllMocks();
  Object.assign(h.state, {
    rpcCalls: [],
    rpcResult: { data: [], error: null },
    selectResult: { data: [], error: null },
    upserts: [],
  });
});

afterEach(() => {
  vi.useRealTimers();
});

describe('sanePriceE6 mutation killers', () => {
  it('bound is the literal $1,000,000 (1e12 micro-USD), same as the other price guards', () => {
    expect(MAX_SANE_PRICE_E6).toBe(1_000_000_000_000n);
    expect(sanePriceE6(1_000_000_000_000n)).toBe(0n);
    expect(sanePriceE6(999_999_999_999n)).toBe(999_999_999_999n);
  });

  it('rejects an absurd $5,000,000 price (bound raised 10x would publish it)', () => {
    expect(sanePriceE6(5_000_000_000_000n)).toBe(0n);
    expect(sanePriceE6(9_999_999_999_999n)).toBe(0n);
  });

  it('keeps a real $500,000 price (bound lowered 10x would drop it)', () => {
    expect(sanePriceE6(500_000_000_000n)).toBe(500_000_000_000n);
  });

  it('keeps the smallest price, 1 micro-USD', () => {
    expect(sanePriceE6(1n)).toBe(1n);
  });

  it('a rejected price is 0n, never the raw value and never clamped to the bound', () => {
    for (const bad of [-1n, -1_000_000n, 1_000_000_000_000n, 18_446_744_073_709_551_615n]) {
      expect(sanePriceE6(bad)).toBe(0n);
    }
  });
});

describe('market_stats volume row mutation killers', () => {
  it('reads the 24h rollup for THIS network only', async () => {
    const sc = make();
    await sc.syncVolumeForAllDBMarkets();
    expect(h.state.rpcCalls).toEqual([{ fn: 'volume_24h_by_slab', args: { p_network: 'testnet' } }]);
  });

  it('upserts into market_stats keyed on slab_address (one row per market)', async () => {
    h.state.rpcResult = { data: [{ slab_address: 'AAAAAAAAAAAA', volume_24h: '1500', trade_count_24h: '7' }], error: null };
    const sc = make();
    await sc.syncVolumeForAllDBMarkets();
    expect(h.state.upserts).toHaveLength(1);
    expect(h.state.upserts[0].table).toBe('market_stats');
    expect(h.state.upserts[0].opts).toEqual({ onConflict: 'slab_address' });
  });

  it('volume and trade count land in their own columns (not swapped)', async () => {
    h.state.rpcResult = { data: [{ slab_address: 'AAAAAAAAAAAA', volume_24h: '123456789', trade_count_24h: 4 }], error: null };
    const sc = make();
    await sc.syncVolumeForAllDBMarkets();
    const [row] = h.state.upserts[0].payload as any[];
    expect(row.volume_24h).toBe(123_456_789);
    expect(row.trade_count_24h).toBe(4);
  });

  it('a volume exactly at MAX_SAFE_INTEGER is still written as a number', async () => {
    h.state.rpcResult = {
      data: [{ slab_address: 'AAAAAAAAAAAA', volume_24h: String(Number.MAX_SAFE_INTEGER), trade_count_24h: 0 }],
      error: null,
    };
    const sc = make();
    await sc.syncVolumeForAllDBMarkets();
    const [row] = h.state.upserts[0].payload as any[];
    expect(row.volume_24h).toBe(Number.MAX_SAFE_INTEGER);
    expect(row.trade_count_24h).toBe(0);
  });
});
