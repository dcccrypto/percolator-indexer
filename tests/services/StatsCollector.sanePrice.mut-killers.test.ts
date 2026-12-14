/**
 * Mutation killers for sanePriceE6 (M1 guard). The existing sanePrice test checks the
 * boundary against the exported constant, so moving the constant itself (1e12 -> 1e13 or
 * 1e11) went unnoticed. These pin the bound to the literal the other price guards use
 * (markPrice.ts, TradeIndexer, webhook: `< 1_000_000_000_000n`) and to real prices.
 */
import { describe, it, expect, vi } from 'vitest';

vi.mock('@percolatorct/shared', () => ({
  config: { allProgramIds: [] },
  createLogger: () => ({ info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() }),
  getConnection: vi.fn(),
  getSupabase: vi.fn(),
  getMarkets: vi.fn(),
  getNetwork: vi.fn(() => 'devnet'),
  withRetry: vi.fn(async (fn: any) => fn()),
  captureException: vi.fn(),
  insertOraclePrice: vi.fn(),
  insertMarket: vi.fn(),
  upsertMarketStats: vi.fn(),
  decodeBase58: vi.fn(),
  parseTradeSize: vi.fn(),
}));
vi.mock('@percolatorct/sdk', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@percolatorct/sdk')>()),
  parseEngine: vi.fn(), parseConfig: vi.fn(), parseParams: vi.fn(), parseAllAccounts: vi.fn(),
  isV17Account: vi.fn(), parseWrapperConfigV17: vi.fn(), parseAssetOracleProfileV17: vi.fn(),
  detectSlabLayout: vi.fn(),
  V17_HEADER_LEN: 16, V17_MARKET_GROUP_OFF: 592, V17_ASSET_ORACLE_PROFILE_LEN: 400,
  IX_TAG: {},
}));

import { sanePriceE6, MAX_SANE_PRICE_E6 } from '../../src/services/StatsCollector.js';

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
