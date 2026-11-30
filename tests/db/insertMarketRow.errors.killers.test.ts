// Mutation killers for src/db/insertMarketRow.ts (insertMarketRow + updateAutoMarketMetadata).
// Each describe names the mutants it fails on. Mocked Supabase only; no real DB.
// Mutants: ~/agent-worker/reports/idx-insertmarketrow-errors-mut/mutants.mjs (P09-P12, E04-E07, U04, U10).
import { describe, it, expect, vi, beforeEach } from "vitest";

const m = vi.hoisted(() => ({
  insert: vi.fn(),
  update: vi.fn(),
  eq: vi.fn(),
  select: vi.fn(),
  readBack: vi.fn(),
  warn: vi.fn(),
}));

vi.mock("@percolatorct/shared", () => ({
  createLogger: vi.fn(() => ({ info: vi.fn(), warn: m.warn, error: vi.fn(), debug: vi.fn() })),
  getNetwork: vi.fn(() => "devnet"),
  getSupabase: vi.fn(() => ({
    from: vi.fn(() => ({ insert: m.insert, update: m.update, select: m.readBack })),
  })),
}));

import { insertMarketRow, updateAutoMarketMetadata } from "../../src/db/insertMarketRow.js";

// Distinct values in every column, so a column copied from another one shows up.
const row = {
  slab_address: "9EPm8nB8Fs7WcEZgE1WGFPTGc6rAzD6GhFJyMm4dEFHn",
  mint_address: "DJ54k4wH92NTtNP8RuHAwG8si1bevXEknzctDdqYN8eC",
  symbol: "UNKNOWN",
  name: "Market 9EPm8nB8",
  decimals: 6,
  deployer: "9sM73A4MvS2ye2Fuvpr1tmkj68iA61eebuRKz1rnGUWa",
  oracle_authority: null,
  initial_price_e6: null,
  max_leverage: 5,
  trading_fee_bps: 5,
  lp_collateral: null,
  matcher_context: null,
  status: "active",
  logo_url: null,
};

beforeEach(() => {
  vi.clearAllMocks();
  const chain: any = { eq: m.eq, select: m.select };
  m.eq.mockReturnValue(chain);
  m.update.mockReturnValue(chain);
  // If a non-23505 error is routed into the 23505 read-back, the row is not there,
  // which the read-back reports as "exists": the failed insert would look harmless.
  const read: any = {
    eq: vi.fn(() => read),
    maybeSingle: vi.fn(async () => ({ data: null, error: null })),
  };
  m.readBack.mockReturnValue(read);
});

describe("insert payload: the caller's row verbatim plus the three overrides (P09-P12)", () => {
  it("null oracle_authority / initial_price_e6 stay null; deployer and fee are the caller's", async () => {
    m.insert.mockResolvedValue({ error: null });
    await expect(insertMarketRow(row)).resolves.toBe("inserted");
    expect(m.insert).toHaveBeenCalledTimes(1);
    expect(m.insert.mock.calls[0][0]).toEqual({
      ...row,
      metadata_source: "auto",
      keeper_status: "pending",
      network: "devnet",
    });
  });

  it("set oracle_authority / initial_price_e6 and a zero fee are kept", async () => {
    m.insert.mockResolvedValue({ error: null });
    const set = { ...row, oracle_authority: "AuthAuthAuth", initial_price_e6: 3630, trading_fee_bps: 0 };
    await expect(insertMarketRow(set)).resolves.toBe("inserted");
    expect(m.insert.mock.calls[0][0]).toMatchObject({
      deployer: set.deployer,
      oracle_authority: "AuthAuthAuth",
      initial_price_e6: 3630,
      trading_fee_bps: 0,
    });
  });
});

describe("only 23505 is a duplicate: every other insert error throws, with no read-back (E04-E07)", () => {
  it.each([
    ["23514", 'new row for relation "markets" violates check constraint "markets_keeper_status_check"'],
    ["23502", 'null value in column "deployer" violates not-null constraint'],
    ["23503", "insert or update on table violates foreign key constraint"],
    ["57014", "canceling statement due to statement timeout"],
    ["PGRST301", "JWT expired"],
    ["", "TypeError: fetch failed"],
  ])("code %j throws and is warned", async (code, message) => {
    m.insert.mockResolvedValue({ error: { code, message, details: "", hint: "" } });
    await expect(insertMarketRow(row)).rejects.toThrow(`insertMarketRow failed: ${message}`);
    expect(m.readBack).not.toHaveBeenCalled();
    expect(m.warn).toHaveBeenCalledWith(
      "insertMarketRow failed",
      expect.objectContaining({ slab: "9EPm8nB8", code, error: message }),
    );
  });
});

describe("the metadata update is scoped to CURRENT_NETWORK, not a literal (U04)", () => {
  it("NETWORK=testnet scopes the update to testnet", async () => {
    vi.stubEnv("NETWORK", "testnet");
    vi.resetModules();
    try {
      const { updateAutoMarketMetadata: upd } = await import("../../src/db/insertMarketRow.js");
      m.select.mockResolvedValue({ data: [{ slab_address: row.slab_address }], error: null });
      expect(await upd(row.slab_address, { symbol: "ABC" })).toBe(true);
      expect(m.eq).toHaveBeenNthCalledWith(2, "network", "testnet");
    } finally {
      vi.unstubAllEnvs();
      vi.resetModules();
    }
  });
});

describe("a codeless update error (fetch failure) is still an error (U10)", () => {
  it("warns and returns false", async () => {
    m.select.mockResolvedValue({ data: null, error: { code: "", message: "TypeError: fetch failed" } });
    expect(await updateAutoMarketMetadata(row.slab_address, { symbol: "ABC" })).toBe(false);
    expect(m.warn).toHaveBeenCalledWith(
      "updateAutoMarketMetadata failed",
      expect.objectContaining({ slab: "9EPm8nB8", code: "", error: "TypeError: fetch failed" }),
    );
  });
});
