/**
 * EvictAndTradeCpi (tag 119) through the real webhook route.
 *
 * Devnet has no real tag-119 tx yet, so the 119 is built the same way as
 * tests/evict119-tradecpi-wiring.test.ts: take the Helius-enhanced `partial` TradeCpi fixture, set data[0] = 119 and
 * prepend the victim account (EvictAndTradeCpi = TradeCpi accounts with the victim in front). The route, the chain
 * echo and the parsers are real; only the DB writers are captured. Mock set as in
 * tests/webhook-payload-shape-drift.test.ts.
 *
 * Pins the unwrap at src/routes/webhook.ts (`unwrapEvictAndTradeIx` in extractTradesFromEnhancedTx). Without it a 119
 * delivery can store 0 rows (lost fill), the victim as trader, the wrong market, or the fill on leg 1.
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import { readFileSync } from "node:fs";

const H = vi.hoisted(() => ({ PROGRAMS: ["ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB", "6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM"] }));
const getAccountInfo = vi.fn();
const getParsedTransactions = vi.fn();
vi.mock("../../src/lib/webhookChainTx.js", async (orig) => {
  const real = await orig<typeof import("../../src/lib/webhookChainTx.js")>();
  const echo = await (await import("../helpers/chainTxEcho.js")).chainTxEchoModule(async () => real);
  return { ...real, txsFromChain: (...a: Parameters<typeof real.txsFromChain>) => echo.txsFromChain(a[0]) };
});
vi.mock("../../src/parsers/lotScale.js", async (orig) => {
  const actual = await orig<typeof import("../../src/parsers/lotScale.js")>();
  return { ...actual, resolveLotExp: async (s: string, a: number) => actual.knownLotExp(s, a) ?? 0 };
});
vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return {
    ...actual,
    config: { ...actual.config, allProgramIds: H.PROGRAMS, webhookSecret: "s3cret" },
    eventBus: { publish: vi.fn(), emit: vi.fn(), on: vi.fn() },
    getConnection: vi.fn(() => ({ getAccountInfo, getParsedTransactions })),
    withRetry: vi.fn(async (fn: () => Promise<unknown>) => fn()),
    captureException: vi.fn(),
  };
});
vi.mock("../../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: vi.fn(async () => undefined) }));
vi.mock("../../src/db/insertTradeRow.js", () => ({
  tradeKey: (r: any) => `${r.tx_signature}|${r.asset_index}|${r.leg_index}`,
  insertTradeRow: vi.fn(),
  insertTradeRows: vi.fn(async (rows: any[]) => rows),
}));
vi.mock("../../src/db/storedLegs.js", async (orig) => ({
  ...(await orig<typeof import("../../src/db/storedLegs.js")>()),
  fetchStoredLegs: vi.fn(async () => []),
  fetchStoredLegsMany: vi.fn(async () => null),
}));
vi.mock("../../src/db/insertV22Events.js", async (orig) => ({
  ...(await orig<typeof import("../../src/db/insertV22Events.js")>()),
  insertV22Events: vi.fn(async (rows: any[]) => rows.length),
}));
import { decodeBase58 } from "@percolatorct/shared";
import { insertTradeRows } from "../../src/db/insertTradeRow.js";
import { webhookRoutes } from "../../src/routes/webhook.js";
import { encodeBase58 } from "../../src/lib/base58.js";

const enhanced = JSON.parse(readFileSync(new URL("../fixtures/tradecpi/helius-enhanced.json", import.meta.url), "utf8")).txs as Record<string, any>;
const PARTIAL = JSON.parse(readFileSync(new URL("../fixtures/tradecpi/partial.json", import.meta.url), "utf8"));
const VICTIM = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const wrapperIx = (tx: any) => tx.instructions.find((i: any) => H.PROGRAMS.includes(i.programId) && i.data.length > 100);

async function post(body: unknown) {
  const res = await webhookRoutes().fetch(new Request("http://x/webhook/trades", { method: "POST", headers: { "content-type": "application/json", authorization: "s3cret" }, body: JSON.stringify(body) }));
  const all = vi.mocked(insertTradeRows).mock.calls.flatMap((c) => c[0] as any[]);
  return { status: res.status, all, rows: all.filter((r) => !r.is_liquidation) };
}

/** The `partial` TradeCpi rewritten as EvictAndTradeCpi: tag 119, victim prepended. Returns the entrant + market. */
function asEvict() {
  const tx = JSON.parse(JSON.stringify(enhanced[PARTIAL.sig]));
  const w = wrapperIx(tx);
  const orig = { trader: w.accounts[0] as string, market: w.accounts[1] as string };
  const b = new Uint8Array(decodeBase58(w.data)!);
  expect(b[0]).toBe(10); // TradeCpi before the rewrite
  b[0] = 119;
  w.data = encodeBase58(b);
  w.accounts = [VICTIM, ...w.accounts];
  return { tx, ...orig };
}

describe("webhook: EvictAndTradeCpi (tag 119) is stored like the TradeCpi it wraps", () => {
  beforeEach(() => {
    vi.mocked(insertTradeRows).mockClear();
    getAccountInfo.mockReset();
    getAccountInfo.mockResolvedValue({ data: Buffer.from(PARTIAL.ctxReturnHex.padEnd(640, "0"), "hex") });
  });

  it("control: the plain TradeCpi stores one executed 483 row on leg 0", async () => {
    const tx = JSON.parse(JSON.stringify(enhanced[PARTIAL.sig]));
    const w = wrapperIx(tx);
    const r = await post([tx]);
    expect(r.status).toBe(200);
    expect(r.rows).toEqual([
      expect.objectContaining({ tx_signature: PARTIAL.sig, size: "483", size_provenance: "matcher_exact", trader: w.accounts[0], slab_address: w.accounts[1], leg_index: 0 }),
    ]);
  });

  it("119: exactly one row, executed 483 matcher_exact, entrant trader, right market, leg 0", async () => {
    const { tx, trader, market } = asEvict();
    expect(trader).not.toBe(VICTIM);
    const r = await post([tx]);
    expect(r.status).toBe(200);
    // Lost fill (unwrap removed / result ignored / error swallowed / raw accounts) -> 0 rows.
    expect(r.rows).toHaveLength(1);
    const [row] = r.rows;
    // Victim must never be stored as the trader, and the slab is the market, not the shifted account.
    expect(row.trader).toBe(trader);
    expect(row.slab_address).toBe(market);
    expect(r.all.some((x) => x.trader === VICTIM || x.slab_address === VICTIM)).toBe(false);
    // The fill keeps leg 0 (no placeholder slot ahead of it) and the exact matcher size.
    expect(row).toEqual(
      expect.objectContaining({ tx_signature: PARTIAL.sig, asset_index: 0, leg_index: 0, size: "483", size_provenance: "matcher_exact" }),
    );
    expect(r.all.filter((x) => x.placeholder)).toEqual([]);
  });

  it("119 and the TradeCpi it wraps store the same row (only the instruction tag and victim differ)", async () => {
    const plain = await post([JSON.parse(JSON.stringify(enhanced[PARTIAL.sig]))]);
    vi.mocked(insertTradeRows).mockClear();
    const evict = await post([asEvict().tx]);
    expect(evict.rows).toEqual(plain.rows);
    expect(evict.rows).toHaveLength(1);
  });
});
