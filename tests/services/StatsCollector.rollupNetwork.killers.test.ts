/**
 * StatsCollector killers (J-20261201-IDX-FOLLOW-STATSROLLUPNETWORKKILLERS).
 *
 * Six source mutants survived every StatsCollector test file at f1844f2
 * (IDX-REPORT-STATSCOLLECTORTESTMUT): the 24h volume rollup asked for another
 * network (V10), the sane-price cap 1000x too high (P3), the sweep no longer noting
 * per-asset lot_exp (P6), a seed-only excluded vault revived (A8), valid >9 mint
 * decimals forced to 6 (R5) and the placeholder grace boundary off by one (T3).
 * Each `it` below fails on one of them and passes on the real source.
 *
 * Fakes follow StatsCollector.behaviour.test.ts, plus: rpc call capture, a
 * noteLotExps spy and CURRENT_NETWORK pinned to "testnet" so any hard-coded network
 * in the rollup call (devnet or mainnet) is caught, not just one of them.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { Keypair, PublicKey } from '@solana/web3.js';

const h = vi.hoisted(() => {
  const state = {
    rpcResult: { data: [] as unknown, error: null as null | { message: string } },
    selectResult: { data: [] as unknown, error: null as null | { message: string } },
    upsertResult: { error: null as null | { message: string } },
    updates: [] as Array<{ table: string; patch: unknown }>,
    upserts: [] as unknown[],
    rpcCalls: [] as unknown[][],
  };
  return {
    state,
    noteLotExps: vi.fn(),
    getAccountInfo: vi.fn(),
    getMultipleAccountsInfo: vi.fn(),
    getParsedAccountInfo: vi.fn(),
    getConnection: vi.fn(),
    getMarketRows: vi.fn(),
    insertMarketRow: vi.fn(),
    updateAutoMarketMetadata: vi.fn(),
    findSlabCreation: vi.fn(),
    resolveAutoMarketFields: vi.fn(),
    v17InitialMarginBps: vi.fn(),
    fetchDasTokenMetadata: vi.fn(),
    resolveIdentitiesByCa: vi.fn(),
    hasWrapperMagic: vi.fn(),
    isMarketResolved: vi.fn(),
    readMarketGroupFields: vi.fn(),
    reportUnknownLayout: vi.fn(),
    noteMarketLayout: vi.fn(),
    isBlockedSlab: vi.fn(),
    setDbRetiredSlabs: vi.fn(),
    parseEngine: vi.fn(),
    parseWrapperConfigV17: vi.fn(),
    parseAssetOracleProfileV17: vi.fn(),
    detectDexType: vi.fn(),
    parseDexPool: vi.fn(),
    logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
  };
});

vi.mock('@percolatorct/shared', () => {
  // Chainable + awaitable stand-in for the PostgREST builder.
  const chain = (table: string, op: { kind: string }) => {
    const c: any = {};
    for (const m of ['select', 'eq', 'is', 'not', 'limit', 'neq', 'in']) c[m] = () => c;
    c.update = (patch: unknown) => {
      op.kind = 'update';
      h.state.updates.push({ table, patch });
      return c;
    };
    c.upsert = (payload: unknown) => {
      h.state.upserts.push(payload);
      return Promise.resolve(h.state.upsertResult);
    };
    c.then = (res: any, rej: any) => {
      if (op.kind === 'update') return Promise.resolve({ error: null }).then(res, rej);
      return Promise.resolve(h.state.selectResult).then(res, rej);
    };
    return c;
  };
  return {
    createLogger: () => h.logger,
    getConnection: h.getConnection,
    // Deliberately NOT the pinned network below: the rollup must use CURRENT_NETWORK.
    getNetwork: () => 'devnet',
    getSupabase: () => ({
      from: (t: string) => chain(t, { kind: 'select' }),
      rpc: vi.fn(async (fn: string, args: unknown) => {
        h.state.rpcCalls.push([fn, args]);
        return h.state.rpcResult;
      }),
    }),
    withRetry: async (fn: any) => fn(),
    addBreadcrumb: vi.fn(),
    captureException: vi.fn(),
  };
});

vi.mock('../../src/network.js', () => ({ CURRENT_NETWORK: 'testnet' }));
vi.mock('@percolatorct/sdk', () => ({
  parseEngine: h.parseEngine,
  detectDexType: h.detectDexType,
  parseDexPool: h.parseDexPool,
  parseWrapperConfigV17: h.parseWrapperConfigV17,
  parseAssetOracleProfileV17: h.parseAssetOracleProfileV17,
  V17_HEADER_LEN: 16,
  V17_ASSET_ORACLE_PROFILE_LEN: 400,
}));
vi.mock('../../src/db/marketRows.js', () => ({ getMarketRows: h.getMarketRows }));
vi.mock('../../src/db/insertMarketRow.js', () => ({
  insertMarketRow: h.insertMarketRow,
  updateAutoMarketMetadata: h.updateAutoMarketMetadata,
}));
vi.mock('../../src/db/autoMarketFields.js', () => ({
  findSlabCreation: h.findSlabCreation,
  resolveAutoMarketFields: h.resolveAutoMarketFields,
  v17InitialMarginBps: h.v17InitialMarginBps,
}));
vi.mock('../../src/services/tokenMetadata.js', () => ({
  fetchDasTokenMetadata: h.fetchDasTokenMetadata,
  placeholderIdentity: (slab: string) => ({ symbol: 'UNKNOWN', name: `Unnamed ${slab.slice(0, 4)}` }),
}));
vi.mock('../../src/services/dexscreener.js', () => ({
  resolveIdentitiesByCa: h.resolveIdentitiesByCa,
  chunkForDexScreener: <T>(items: T[], size = 30) => {
    const out: T[][] = [];
    for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
    return out;
  },
}));
vi.mock('../../src/layout/resolve.js', () => ({
  hasWrapperMagic: h.hasWrapperMagic,
  isMarketResolved: h.isMarketResolved,
  readMarketGroupFields: h.readMarketGroupFields,
  reportUnknownLayout: h.reportUnknownLayout,
}));
vi.mock('../../src/layout/marketVersions.js', () => ({ noteMarketLayout: h.noteMarketLayout }));
vi.mock('../../src/parsers/lotScale.js', () => ({ noteLotExps: h.noteLotExps }));
vi.mock('../../src/blocklist.js', () => ({
  isBlockedSlab: h.isBlockedSlab,
  setDbRetiredSlabs: h.setDbRetiredSlabs,
}));

import {
  StatsCollector,
  MAX_SANE_PRICE_E6,
  PLACEHOLDER_REGISTRATION_GRACE_MS,
  sanePriceE6,
} from '../../src/services/StatsCollector.js';

const newKey = () => Keypair.generate().publicKey;
const slab = () => newKey().toBase58();
const MINT = newKey();

function market(over: Record<string, any> = {}) {
  return {
    market: {
      programId: newKey(),
      config: { collateralMint: MINT, indexFeedId: newKey() },
      params: { initialMarginBps: 1000n },
      ...over,
    },
  };
}
/** A hyperp market (all-zero indexFeedId) with a pool that does not resolve: a placeholder candidate. */
function hyperp() {
  return market({ config: { collateralMint: MINT, indexFeedId: new PublicKey(new Uint8Array(32)), dexPool: newKey() } });
}

function make(markets: Map<string, any> = new Map()) {
  const sc = new StatsCollector({ getMarkets: vi.fn(() => markets) } as any);
  (sc as any)._running = true;
  return sc as any;
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.clearAllMocks();
  for (const f of [h.noteMarketLayout, h.readMarketGroupFields, h.parseWrapperConfigV17, h.parseAssetOracleProfileV17,
    h.getAccountInfo, h.getMultipleAccountsInfo, h.insertMarketRow, h.getMarketRows, h.detectDexType, h.parseDexPool,
    h.v17InitialMarginBps, h.isMarketResolved]) f.mockReset();
  Object.assign(h.state, {
    rpcResult: { data: [], error: null },
    selectResult: { data: [], error: null },
    upsertResult: { error: null },
    updates: [],
    upserts: [],
    rpcCalls: [],
  });
  h.getConnection.mockReturnValue({
    getAccountInfo: h.getAccountInfo,
    getMultipleAccountsInfo: h.getMultipleAccountsInfo,
    getParsedAccountInfo: h.getParsedAccountInfo,
    getSignaturesForAddress: vi.fn(),
    getTransaction: vi.fn(),
    rpcEndpoint: 'https://devnet.example',
  });
  h.getMarketRows.mockResolvedValue([]);
  h.getParsedAccountInfo.mockResolvedValue({ value: null });
  h.findSlabCreation.mockResolvedValue({ creator: 'Creator', blockTime: null });
  h.resolveAutoMarketFields.mockReturnValue({
    deployer: 'Deployer',
    oracle_authority: 'Oracle',
    initial_price_e6: 1,
    trading_fee_bps: 10,
  });
  h.fetchDasTokenMetadata.mockResolvedValue(null);
  h.isBlockedSlab.mockReturnValue(false);
  h.hasWrapperMagic.mockReturnValue(false);
  h.isMarketResolved.mockReturnValue(false);
  h.updateAutoMarketMetadata.mockResolvedValue(true);
  h.resolveIdentitiesByCa.mockResolvedValue(new Map());
  h.parseEngine.mockReturnValue({ vault: 5_000_000n, numUsedAccounts: 3 });
});

afterEach(() => {
  vi.useRealTimers();
});

describe('V10: the 24h volume rollup is scoped to this network', () => {
  it('asks volume_24h_by_slab for CURRENT_NETWORK only and stamps the row with it', async () => {
    h.state.rpcResult = { data: [{ slab_address: 'SLAB1111', volume_24h: '42', trade_count_24h: '3' }], error: null };
    await make().syncVolumeForAllDBMarkets();
    expect(h.state.rpcCalls).toEqual([['volume_24h_by_slab', { p_network: 'testnet' }]]);
    expect(h.state.upserts).toHaveLength(1);
    expect(h.state.upserts[0]).toEqual([
      expect.objectContaining({ slab_address: 'SLAB1111', volume_24h: 42, trade_count_24h: 3, network: 'testnet' }),
    ]);
  });
});

describe('P3: the sane-price cap is $1,000,000 in e6 units', () => {
  it('pins MAX_SANE_PRICE_E6 to 1e12 by literal', () => {
    expect(MAX_SANE_PRICE_E6).toBe(1_000_000_000_000n);
  });

  it('drops a price at or above $1e6 and keeps one just below it', () => {
    expect(sanePriceE6(1_000_000_000_000n)).toBe(0n);
    expect(sanePriceE6(5_000_000_000_000n)).toBe(0n); // $5M: through a x1000 cap
    expect(sanePriceE6(999_999_999_999n)).toBe(999_999_999_999n);
  });
});

describe('P6: the sweep notes per-asset lot exponents for every slab it reads', () => {
  it('passes each slab\'s own account bytes to noteLotExps', async () => {
    const a = slab();
    const b = slab();
    h.getMultipleAccountsInfo.mockResolvedValue([{ data: Buffer.alloc(64, 0xaa) }, { data: Buffer.alloc(64, 0xbb) }]);
    await make(new Map([[a, market()], [b, market()]])).collect();
    expect(h.noteLotExps).toHaveBeenCalledTimes(2);
    const calls = new Map(h.noteLotExps.mock.calls.map(([s, d]: [string, Uint8Array]) => [s, d]));
    expect([...calls.get(a)!]).toEqual(new Array(64).fill(0xaa));
    expect([...calls.get(b)!]).toEqual(new Array(64).fill(0xbb));
  });
});

describe('A8: an excluded market is revived only above the 1_000_000 creation seed', () => {
  const run = async (vault: bigint) => {
    const s = slab();
    h.getMarketRows.mockResolvedValue([{ slab_address: s, indexer_excluded: true }]);
    h.getMultipleAccountsInfo.mockResolvedValue([{ data: Buffer.alloc(100) }]);
    h.parseEngine.mockReturnValue({ vault, numUsedAccounts: 0 });
    await make(new Map([[s, market()]])).collect();
    return h.state.updates.filter((u) => u.table === 'markets');
  };

  it('a vault of exactly the seed with no accounts stays hidden', async () => {
    expect(await run(1_000_000n)).toHaveLength(0);
  });

  it('control: one lamport above the seed is revived', async () => {
    expect(await run(1_000_001n)).toEqual([
      expect.objectContaining({ patch: expect.objectContaining({ indexer_excluded: false }) }),
    ]);
  });
});

describe('R5: valid mint decimals up to 18 are kept', () => {
  it.each([10, 12, 18])('decimals %i are written as-is, not clamped to 6', async (d) => {
    h.getParsedAccountInfo.mockResolvedValue({ value: { data: { parsed: { info: { decimals: d } } } } });
    await make(new Map([[slab(), market()]])).registerNewMarkets();
    expect(h.insertMarketRow).toHaveBeenCalledTimes(1);
    expect(h.insertMarketRow.mock.calls[0][0].decimals).toBe(d);
  });

  it('control: 19 decimals fall back to 6', async () => {
    h.getParsedAccountInfo.mockResolvedValue({ value: { data: { parsed: { info: { decimals: 19 } } } } });
    await make(new Map([[slab(), market()]])).registerNewMarkets();
    expect(h.insertMarketRow.mock.calls[0][0].decimals).toBe(6);
  });
});

describe('T3: the placeholder grace window is exclusive at its end', () => {
  const NOW = 1_700_000_000_000;
  const run = async (ageMs: number) => {
    vi.setSystemTime(NOW);
    h.getAccountInfo.mockResolvedValue(null);
    h.findSlabCreation.mockResolvedValue({ creator: 'C', blockTime: (NOW - ageMs) / 1000 });
    await make(new Map([[slab(), hyperp()]])).registerNewMarkets();
    return h.insertMarketRow.mock.calls.length;
  };

  it('a placeholder market exactly PLACEHOLDER_REGISTRATION_GRACE_MS old is registered', async () => {
    expect(await run(PLACEHOLDER_REGISTRATION_GRACE_MS)).toBe(1);
  });

  it('control: one second younger is still deferred', async () => {
    expect(await run(PLACEHOLDER_REGISTRATION_GRACE_MS - 1000)).toBe(0);
  });
});
