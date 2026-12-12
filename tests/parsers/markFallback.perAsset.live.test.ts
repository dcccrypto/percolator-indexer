/**
 * Live-devnet differential for the per-asset mark-EWMA fallback (runs offline from a dated capture).
 *
 * tests/parsers/markFallback.perAsset.test.ts proves the fallback prices asset N with asset N's own oracle-profile
 * mark_ewma_e6 (not the wrapper-config one at offset 248, which is asset 0's) on SDK-stamped slabs and two
 * 2026-11-24 captures. This file repeats that check on EVERY v2.2 multi-asset market under
 * PROGRAM_IDS_DEVNET_V22.percolator as of 2026-12-12:
 *
 *   tests/fixtures/v22-multiasset-markets-devnet-20261212.fixture.json
 *   public devnet RPC, getProgramAccounts (588 accounts, 71 kind=Market, all VERSION 19), then one
 *   getMultipleAccounts read at slot 532411277 (confirmed). 3 markets have >= 2 asset slots, 5 each = 15 assets.
 *
 * Per asset it compares (a) the price the poll (TradeIndexerPolling.readMarkPriceFromSlab), stream (readMarkPriceE6)
 * and webhook (parseMarkPriceE6FromAccountBytes) paths store when the fallback runs, against (b) the SDK decode
 * of that asset's oracle profile (parseAssetOracleProfileV17(...).markEwmaE6, recorded in the fixture at capture
 * time and re-decoded here), plus a literal profile +168 read. The slot/profile offsets come from the SDK geometry,
 * so they are anchored to chain separately: each asset's profile mark is within 1% of its own effective_price (a
 * different on-chain field), and the cfg mark @248 equals asset 0's profile mark.
 *
 * Today the fallback is not reached on any of the 15 assets: every effective_price is in (0, 1e12). So the
 * fallback is forced by overwriting the asset's effective_price with 0 and with 1e12 (the two rejected cases).
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import { readFileSync } from "node:fs";
import { PROGRAM_IDS_DEVNET_V22, parseAssetOracleProfileV17, parseWrapperConfigV17, resolveMarketGeometry } from "@percolatorct/sdk";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, config: { ...actual.config, allProgramIds: [] }, getConnection: vi.fn(), withRetry: vi.fn(async (fn: () => Promise<unknown>) => fn()) };
});
vi.mock("../../src/db/insertTradeRow.js", () => ({ insertTradeRow: vi.fn(), insertTradeRows: vi.fn(), tradeKey: vi.fn() }));
vi.mock("../../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: vi.fn(), assertSkippedSignatureSinkReady: vi.fn() }));

import { TradeIndexerPolling } from "../../src/services/TradeIndexer.js";
import { readAssetEffectivePriceE6, readMarkPriceE6 } from "../../src/parsers/markPrice.js";
import { parseMarkPriceE6FromAccountBytes } from "../../src/routes/webhook.js";
import { resetLotExpCache } from "../../src/parsers/lotScale.js";

interface LiveAsset { asset: number; lot_exp: number; effective_price_e6: string; sdk_profile_mark_ewma_e6: string }
interface LiveMarket { slab: string; len: number; slot_count: number; cfg_mark_ewma_248_e6: string; data: string; assets: LiveAsset[] }
const fx = JSON.parse(readFileSync(new URL("../fixtures/v22-multiasset-markets-devnet-20261212.fixture.json", import.meta.url), "utf8")) as {
  captured_at: string; slot: number; slot_max: number; program: string; total_market_accounts: number; markets: LiveMarket[];
};

const PRICE_CAP = 1_000_000_000_000n; // every fallback site rejects >= 1e12
const PROFILE_EWMA_OFF = 168; // AssetOracleProfileV17.mark_ewma_e6
const geom = (d: Uint8Array) => resolveMarketGeometry(d, { parser: "markFallback.live.test", strictLength: false });
const effOff = (d: Uint8Array, a: number) => { const g = geom(d); return g.engineOff(a) + g.layout.assetState.effectivePrice; };
const profileOff = (d: Uint8Array, a: number) => { const g = geom(d); return g.slotOff(a) + g.layout.wrapperSlot.oracleProfile; };

/** The three fallback sites. poll/webhook store a per-token price; the stream reader returns raw e6 per lot. */
async function allPaths(data: Buffer, slab: string, asset: number): Promise<{ poll: number; stream: number | null; webhook: number }> {
  const conn = { getAccountInfo: async () => ({ data }) };
  resetLotExpCache();
  const poll = await (new TradeIndexerPolling() as any).readMarkPriceFromSlab(conn, slab, asset);
  resetLotExpCache();
  const stream = await readMarkPriceE6(conn as never, slab, asset);
  resetLotExpCache();
  const webhook = parseMarkPriceE6FromAccountBytes(new Uint8Array(data), asset, slab);
  return { poll, stream, webhook };
}

const cases = fx.markets.flatMap((m) => m.assets.map((a) => ({ ...a, slab: m.slab, data: m.data, cfg: m.cfg_mark_ewma_248_e6, label: `${m.slab.slice(0, 6)}#${a.asset}` })));

describe("live devnet capture 2026-12-12 (slot 532411277): every v2.2 multi-asset market", () => {
  beforeEach(() => resetLotExpCache());

  it("is the full set: 71 v2.2 markets under the SDK's devnet v2.2 wrapper, 3 with >= 2 assets, 15 assets, one slot", () => {
    expect(fx.program).toBe(PROGRAM_IDS_DEVNET_V22.percolator);
    expect(fx.captured_at.slice(0, 10)).toBe("2026-12-12");
    expect(fx.slot).toBe(532_411_277);
    expect(fx.slot_max).toBe(fx.slot);
    expect(fx.total_market_accounts).toBe(71);
    expect(fx.markets.map((m) => m.slab)).toEqual([
      "2xhsLP9NLkUMMsCsyzkHM9R1zsVU2V2vDo6v9WuPBzVw",
      "3vW8VARnfB4y3QdJaWYebSv5WQvChnAHFL3MNLSH4JAy",
      "869FCGZEEvqH56RN5KMBeGRL3QmerJ7d9Wniq1bstacd",
    ]);
    expect(cases).toHaveLength(15);
    for (const m of fx.markets) {
      const d = Buffer.from(m.data, "base64");
      expect(d.length).toBe(m.len);
      expect(d.readUInt16LE(8)).toBe(19);
      expect(geom(d).slotCount).toBe(m.slot_count);
      expect(m.assets.map((a) => a.asset)).toEqual([...Array(m.slot_count).keys()]);
      // The cfg mark @248 is asset 0's profile mark on chain.
      expect(parseWrapperConfigV17(d, 16).markEwmaE6.toString()).toBe(m.cfg_mark_ewma_248_e6);
      expect(m.cfg_mark_ewma_248_e6).toBe(m.assets[0].sdk_profile_mark_ewma_e6);
    }
  });

  it("the capture can tell the right mark from asset 0's: 7 non-zero assets have a profile mark != cfg @248", () => {
    const differ = cases.filter((c) => c.asset > 0 && c.sdk_profile_mark_ewma_e6 !== c.cfg).map((c) => c.label);
    expect(differ).toEqual(["2xhsLP#1", "2xhsLP#2", "2xhsLP#4", "869FCG#1", "869FCG#2", "869FCG#3", "869FCG#4"]);
  });

  it("fallback live today: 0 of 15 assets have effective_price 0 or >= 1e12, and the indexer reads all 15 as effective", () => {
    const live = cases.filter((c) => { const v = BigInt(c.effective_price_e6); return v <= 0n || v >= PRICE_CAP; });
    expect(live.map((c) => c.label)).toEqual([]);
    const notEffective = cases.filter((c) => readAssetEffectivePriceE6(Buffer.from(c.data, "base64"), c.asset) === null);
    expect(notEffective.map((c) => c.label)).toEqual([]);
  });

  it.each(cases)("$label: SDK profile decode at capture == re-decode == literal profile+168 read, and within 1% of effective_price", (c) => {
    const d = Buffer.from(c.data, "base64");
    expect(d.readBigUInt64LE(effOff(d, c.asset)).toString()).toBe(c.effective_price_e6);
    expect(parseAssetOracleProfileV17(d, profileOff(d, c.asset)).markEwmaE6.toString()).toBe(c.sdk_profile_mark_ewma_e6);
    expect(d.readBigUInt64LE(profileOff(d, c.asset) + PROFILE_EWMA_OFF).toString()).toBe(c.sdk_profile_mark_ewma_e6);
    const mark = Number(c.sdk_profile_mark_ewma_e6), eff = Number(c.effective_price_e6);
    expect(Math.abs(mark - eff) / eff).toBeLessThan(0.01);
  });

  for (const [why, forced] of [["0", 0n], ["1e12 (out of range)", PRICE_CAP]] as const) {
    it.each(cases)(`$label: effective_price forced to ${why} -> poll, stream and webhook store the asset's own SDK profile mark`, async (c) => {
      const d = Buffer.from(c.data, "base64");
      d.writeBigUInt64LE(forced, effOff(d, c.asset));
      expect(readAssetEffectivePriceE6(d, c.asset)).toBeNull(); // the fallback is what runs
      const mark = BigInt(c.sdk_profile_mark_ewma_e6);
      expect(mark > 0n && mark < PRICE_CAP).toBe(true);
      expect(c.lot_exp).toBe(0); // every captured asset; per-token = e6 / 1e6 (lot_exp > 0 is not on devnet today)
      const perToken = Number(mark) / 1_000_000;
      expect(await allPaths(d, c.slab, c.asset)).toEqual({ poll: perToken, stream: Number(mark), webhook: perToken });
    });
  }
});
