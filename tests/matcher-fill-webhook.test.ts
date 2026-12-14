/**
 * #213 / #221 on the webhook path, with REAL Helius enhanced payloads (real IX_TAG, real base58).
 * The matcher call is nested under the wrapper instruction in `instructions[].innerInstructions`.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { readFileSync } from "node:fs";

const PROGRAM = "ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB";
const getAccountInfo = vi.fn();

// These tests are about sizes/prices/dedup, not lot scale: a cold lot_exp cache reads as lot 0 here (the pre-fix
// behaviour) instead of triggering a slab read. The cold-cache behaviour is covered in tests/lotScale-coldCache-*.test.ts.
// Payloads here are hand-built and not modelled as RPC transactions: the chain "confirms" each one as sent (D1 lookup is tested in tests/lib/webhookChainTx.test.ts).
vi.mock("../src/lib/webhookChainTx.js", async (orig) => (await import("./helpers/chainTxEcho.js")).chainTxEchoModule(orig as never));
vi.mock("../src/parsers/lotScale.js", async (orig) => {
  const actual = await orig<typeof import("../src/parsers/lotScale.js")>();
  return { ...actual, resolveLotExp: async (s: string, a: number) => actual.knownLotExp(s, a) ?? 0 };
});
vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return {
    ...actual,
    config: { ...actual.config, allProgramIds: ["ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB"], webhookSecret: "s3cret" },
    eventBus: { publish: vi.fn(), emit: vi.fn(), on: vi.fn() },
    getConnection: vi.fn(() => ({ getAccountInfo })),
    withRetry: vi.fn(async (fn: () => Promise<unknown>) => fn()),
    captureException: vi.fn(),
  };
});
const recordSkipped = vi.fn(async () => undefined);
vi.mock("../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: (...a: unknown[]) => recordSkipped(...(a as [])) }));
vi.mock("../src/db/insertTradeRow.js", () => ({
  tradeKey: (r: any) => `${r.tx_signature}|${r.asset_index}|${r.leg_index}`,
  insertTradeRow: vi.fn(),
  insertTradeRows: vi.fn(async (rows: any[]) => rows),
}));

const storedLegs: { rows: any[] | null } = { rows: [] };
vi.mock("../src/db/storedLegs.js", async (orig) => ({
  ...(await orig<typeof import("../src/db/storedLegs.js")>()),
  fetchStoredLegs: vi.fn(async () => storedLegs.rows),
  fetchStoredLegsMany: vi.fn(async () => null),
}));
import { insertTradeRows } from "../src/db/insertTradeRow.js";
import { webhookRoutes } from "../src/routes/webhook.js";

const enhanced = JSON.parse(readFileSync(new URL("./fixtures/tradecpi/helius-enhanced.json", import.meta.url), "utf8")).txs as Record<string, any>;
const classic = (n: string) => JSON.parse(readFileSync(new URL(`./fixtures/tradecpi/${n}.json`, import.meta.url), "utf8"));

async function deliver(tx: unknown) {
  const app = webhookRoutes();
  const res = await app.fetch(new Request("http://x/webhook/trades", { method: "POST", headers: { "content-type": "application/json", authorization: "s3cret" }, body: JSON.stringify([tx]) }));
  expect(res.status).toBe(200);
  return vi.mocked(insertTradeRows).mock.calls.flatMap((c) => c[0] as any[]);
}
const ctxReturnBytes = (hex: string) => Buffer.from(hex.padEnd(640, "0"), "hex"); // 320-byte account

// First-use costs (undici's lazy Request/Response, web3/crypto init in the route's first parse, the legacy slab
// decode) were landing inside the first cases: 100-200 ms idle, more under gate load. They are one-off per worker,
// and vitest times only test and hook bodies, not module evaluation. So push throwaway deliveries through a separate
// app at module load: the exact-size path, the "already stored" pre-check path and the legacy (undecodable matcher
// call -> slab read) path. beforeEach resets every mock and the stored legs, so no case depends on this.
await (async () => {
  const f = classic("partial");
  const post = (tx: unknown) => webhookRoutes().fetch(new Request("http://x/webhook/trades", { method: "POST", headers: { "content-type": "application/json", authorization: "s3cret" }, body: JSON.stringify([tx]) }));
  getAccountInfo.mockResolvedValue({ data: ctxReturnBytes(f.ctxReturnHex) });
  await post(enhanced[f.sig]);
  const wire = enhanced[f.sig].instructions.find((i: any) => i.programId === PROGRAM && i.data.length > 100);
  storedLegs.rows = [{ slab_address: wire.accounts[1], asset_index: 0, leg_index: 0, trader: wire.accounts[0], side: "short", size: "483", is_liquidation: false }];
  await post(enhanced[f.sig]);
  storedLegs.rows = [];
  const legacy = JSON.parse(JSON.stringify(enhanced[f.sig]));
  for (const i of legacy.instructions) for (const n of i.innerInstructions ?? []) if (n.programId === i.accounts?.[4]) n.data = "1";
  const slab = JSON.parse(readFileSync(new URL("./fixtures/v18-market-link.json", import.meta.url), "utf8"));
  getAccountInfo.mockResolvedValue({ data: Buffer.from(slab.dataBase64, "base64") });
  await post(legacy);
  // error / skip / deadline paths: a rejected read (500), a null read under strict mode, a payload without inner instructions, a hung read past a 5 ms budget
  const clip = classic("clipFull");
  getAccountInfo.mockRejectedValue(new Error("429 Too Many Requests"));
  await post(enhanced[clip.sig]);
  getAccountInfo.mockResolvedValue(null);
  process.env.TRADECPI_UNVERIFIED_SIZE = "skip";
  await post(enhanced[classic("issue213Partial").sig]);
  delete process.env.TRADECPI_UNVERIFIED_SIZE;
  const bare = JSON.parse(JSON.stringify(enhanced[f.sig]));
  for (const i of bare.instructions) delete i.innerInstructions;
  await post(bare);
  getAccountInfo.mockImplementation(() => new Promise(() => {}));
  process.env.TRADECPI_DELIVERY_BUDGET_MS = "5";
  await post(enhanced[clip.sig]);
  delete process.env.TRADECPI_DELIVERY_BUDGET_MS;
  getAccountInfo.mockReset();
  vi.mocked(insertTradeRows).mockClear();
  recordSkipped.mockClear();
})();

describe("webhook: TradeCpi rows carry the executed size and the booked price", () => {
  afterEach(() => { vi.useRealTimers(); });
  beforeEach(() => { storedLegs.rows = []; vi.mocked(insertTradeRows).mockClear(); getAccountInfo.mockReset(); recordSkipped.mockClear(); });

  it("matcher partial fill: row is the executed 483, priced at the booked price, NOT the 29.041225 request", async () => {
    const f = classic("partial");
    getAccountInfo.mockResolvedValue({ data: ctxReturnBytes(f.ctxReturnHex) });
    const rows = await deliver(enhanced[f.sig]);
    expect(rows.filter((r) => !r.is_liquidation)).toEqual([expect.objectContaining({ size: "483", price: 13.861751, side: "short", tx_signature: f.sig, leg_index: 0, size_provenance: "matcher_exact" })]);
    expect(getAccountInfo).toHaveBeenCalledTimes(1); // the matcher context, never the slab
    expect(getAccountInfo.mock.calls[0][0].toBase58()).toBe(f.ctx);
  });

  it("zero fill (no matcher call): nothing written, not even a context read, and not reported as skipped", async () => {
    const f = classic("zeroNoMatcherCall");
    const rows = await deliver(enhanced[f.sig]);
    expect(rows).toEqual([]);
    expect(getAccountInfo).not.toHaveBeenCalled();
    expect(recordSkipped).not.toHaveBeenCalled();
  });

  it("#213 transaction after its context was overwritten: row at the matcher-requested size and booked price, NOT recorded as skipped", async () => {
    const f = classic("issue213Partial");
    getAccountInfo.mockResolvedValue({ data: ctxReturnBytes(classic("full").ctxReturnHex) });
    const rows = await deliver(enhanced[f.sig]);
    expect(rows).toEqual([expect.objectContaining({ size: "822500", price: 121.580511, side: "long", leg_index: 0, size_provenance: "matcher_request_upper_bound" })]);
    expect(recordSkipped).not.toHaveBeenCalled();
  });

  it("an already stored leg costs NO matcher-context RPC read and writes nothing", async () => {
    const f = classic("partial");
    const wire = enhanced[f.sig].instructions.find((i: any) => i.programId === PROGRAM && i.data.length > 100);
    storedLegs.rows = [{ slab_address: wire.accounts[1], asset_index: 0, leg_index: 0, trader: wire.accounts[0], side: "short", size: "483", is_liquidation: false }];
    getAccountInfo.mockResolvedValue({ data: ctxReturnBytes(f.ctxReturnHex) });
    expect(await deliver(enhanced[f.sig])).toEqual([]);
    expect(getAccountInfo).not.toHaveBeenCalled();
    // negative control: the same leg number but another asset is NOT stored -> read and written
    storedLegs.rows = [{ slab_address: wire.accounts[1], asset_index: 1, leg_index: 0, trader: wire.accounts[0], side: "short", size: "483", is_liquidation: false }];
    expect((await deliver(enhanced[f.sig])).filter((r) => !r.is_liquidation)).toHaveLength(1);
    expect(getAccountInfo).toHaveBeenCalledTimes(1);
  });

  it("the fallback price fetch (legacy leg) is under the per-delivery deadline: a hung RPC answers 500 on the first delivery, the redelivery runs through", async () => {
    const f = classic("partial");
    const tx = JSON.parse(JSON.stringify(enhanced[f.sig]));
    for (const i of tx.instructions) for (const n of i.innerInstructions ?? []) if (n.programId === i.accounts?.[4]) n.data = "1"; // undecodable matcher call -> legacy -> extractPrice
    const slab = JSON.parse(readFileSync(new URL("./fixtures/v18-market-link.json", import.meta.url), "utf8"));
    getAccountInfo.mockImplementationOnce(() => new Promise(() => {})).mockResolvedValue({ data: Buffer.from(slab.dataBase64, "base64") });
    process.env.TRADECPI_DELIVERY_BUDGET_MS = "150";
    try {
      const app = webhookRoutes();
      const post = () => app.fetch(new Request("http://x/webhook/trades", { method: "POST", headers: { "content-type": "application/json", authorization: "s3cret" }, body: JSON.stringify([tx]) }));
      // Fake clock, no wall-clock bound: the first read never settles, so the 500 can only come from the 150 ms
      // deadline firing (advanced by hand), not from the read finishing or a retry wait elapsing.
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
      const first = post();
      let settled = false;
      void first.then(() => { settled = true; });
      await vi.advanceTimersByTimeAsync(149);
      expect(settled).toBe(false); // deadline not reached yet: still waiting on the hung read
      await vi.advanceTimersByTimeAsync(2);
      expect((await first).status).toBe(500);
      vi.useRealTimers();
      expect(getAccountInfo).toHaveBeenCalledTimes(1); // one read, no retry attempt behind the 500
      expect(vi.mocked(insertTradeRows).mock.calls.flatMap((c) => c[0] as any[])).toEqual([]);
      expect((await post()).status).toBe(200);
      expect(vi.mocked(insertTradeRows).mock.calls.flatMap((c) => c[0] as any[]).map((r) => r.size)).toEqual(["29041225"]);
    } finally { vi.useRealTimers(); delete process.env.TRADECPI_DELIVERY_BUDGET_MS; }
  });

  it("strict mode: no row, signature recorded", async () => {
    const f = classic("issue213Partial");
    process.env.TRADECPI_UNVERIFIED_SIZE = "skip";
    try {
      getAccountInfo.mockResolvedValue(null);
      expect(await deliver(enhanced[f.sig])).toEqual([]);
      expect(recordSkipped).toHaveBeenCalledWith([expect.objectContaining({ signature: f.sig, error: expect.stringContaining("size-unverified") })]);
    } finally { delete process.env.TRADECPI_UNVERIFIED_SIZE; }
  });

  it("a payload without nested innerInstructions writes NO row at the wire (request) size: recorded, leg held, the poll path stores the fill", async () => {
    const f = classic("partial");
    const tx = JSON.parse(JSON.stringify(enhanced[f.sig]));
    for (const i of tx.instructions) delete i.innerInstructions;
    const rows = (await deliver(tx)).filter((r) => !r.is_liquidation);
    expect(rows).toEqual([]);
    expect(recordSkipped).toHaveBeenCalledWith([expect.objectContaining({ signature: f.sig, error: expect.stringContaining("no innerInstructions") })]);
  });

  it("an undecodable matcher call (unrecognised layout) writes what main writes today: wire size, existing price logic; not dropped, not recorded as skipped", async () => {
    const f = classic("partial");
    const tx = JSON.parse(JSON.stringify(enhanced[f.sig]));
    for (const i of tx.instructions) for (const n of i.innerInstructions ?? []) if (n.programId === i.accounts?.[4]) n.data = "1";
    const slab = JSON.parse(readFileSync(new URL("./fixtures/v18-market-link.json", import.meta.url), "utf8"));
    getAccountInfo.mockResolvedValue({ data: Buffer.from(slab.dataBase64, "base64") });
    const rows = (await deliver(tx)).filter((r) => !r.is_liquidation);
    expect(rows).toEqual([expect.objectContaining({ size: "29041225", side: "short", price: 13.614586 })]);
    expect(recordSkipped).not.toHaveBeenCalled();
  });

  it("N3: context overwritten and the post-clip request (189226154805) is smaller than the wire size (378397480755): the REQUEST size is written", async () => {
    const f = classic("clipFull");
    getAccountInfo.mockResolvedValue({ data: ctxReturnBytes(classic("full").ctxReturnHex) }); // another trade's answer
    const rows = (await deliver(enhanced[f.sig])).filter((r) => !r.is_liquidation);
    expect(rows.map((r) => r.size)).toEqual(["189226154805"]);
  });

  it("F2: a transport error on the context read answers 500 and writes no size; the redelivery falls back to the post-clip request", async () => {
    const f = classic("clipFull");
    getAccountInfo.mockRejectedValue(new Error("429 Too Many Requests"));
    const app = webhookRoutes();
    const post = () => app.fetch(new Request("http://x/webhook/trades", { method: "POST", headers: { "content-type": "application/json", authorization: "s3cret" }, body: JSON.stringify([enhanced[f.sig]]) }));
    expect((await post()).status).toBe(500);
    expect(vi.mocked(insertTradeRows).mock.calls.flatMap((c) => c[0] as any[])).toEqual([]);
    expect((await post()).status).toBe(200); // second delivery of the same signature: fallback
    expect(vi.mocked(insertTradeRows).mock.calls.flatMap((c) => c[0] as any[]).map((r) => r.size)).toEqual(["189226154805"]);
  });

  it("F2: rows of the OTHER transactions in the same delivery are written (not lost) when one needs a retry, and are not doubled on the redelivery", async () => {
    const good = classic("partial"), flaky = classic("clipFull");
    getAccountInfo.mockImplementation(async (pk: any) => {
      if (pk.toBase58() === good.ctx) return { data: ctxReturnBytes(good.ctxReturnHex) };
      throw new Error("transport error: socket hang up");
    });
    const app = webhookRoutes();
    const body = JSON.stringify([enhanced[good.sig], enhanced[flaky.sig]]);
    const post = () => app.fetch(new Request("http://x/webhook/trades", { method: "POST", headers: { "content-type": "application/json", authorization: "s3cret" }, body }));
    expect((await post()).status).toBe(500);
    const first = vi.mocked(insertTradeRows).mock.calls.flatMap((c) => c[0] as any[]);
    expect(first.map((r) => r.tx_signature)).toEqual([good.sig]);
    // redelivery: the good leg is already stored (pre-check, no RPC), the flaky one now falls back
    storedLegs.rows = first.map((r) => ({ slab_address: r.slab_address, asset_index: r.asset_index, leg_index: r.leg_index, trader: r.trader, side: r.side, size: r.size, is_liquidation: false }));
    getAccountInfo.mockClear();
    expect((await post()).status).toBe(200);
    const all = vi.mocked(insertTradeRows).mock.calls.flatMap((c) => c[0] as any[]);
    expect(all.filter((r) => r.tx_signature === good.sig)).toHaveLength(1); // not doubled
    expect(all.filter((r) => r.tx_signature === flaky.sig).map((r) => r.size)).toEqual(["189226154805"]);
  });

  it("residual duplicate: a leg stored before the executed size was read (wire size, other leg number) is the same fill even though the new size differs", async () => {
    const f = classic("clipFull");
    const wire = enhanced[f.sig].instructions.find((i: any) => i.programId === PROGRAM && i.data.length > 100);
    storedLegs.rows = [{ slab_address: wire.accounts[1], asset_index: 0, leg_index: 5, trader: wire.accounts[0], side: "short", size: "378397480755", is_liquidation: false }];
    getAccountInfo.mockResolvedValue({ data: ctxReturnBytes(classic("full").ctxReturnHex) });
    expect(await deliver(enhanced[f.sig])).toEqual([]);
    // negative control: another trader's row is not this fill
    storedLegs.rows = [{ slab_address: wire.accounts[1], asset_index: 0, leg_index: 5, trader: "11111111111111111111111111111111", side: "short", size: "378397480755", is_liquidation: false }];
    expect((await deliver(enhanced[f.sig])).filter((r) => !r.is_liquidation)).toHaveLength(1);
  });

  it("real payload yields exactly one row; the matcher program's own instruction is not mistaken for a trade", async () => {
    const f = classic("partial");
    getAccountInfo.mockResolvedValue({ data: ctxReturnBytes(f.ctxReturnHex) });
    const tx = JSON.parse(JSON.stringify(enhanced[f.sig]));
    // the dead tx-level loop used to scan this shape; the real format never has it
    tx.innerInstructions = [{ instructions: tx.instructions.flatMap((i: any) => i.innerInstructions ?? []) }];
    const rows = (await deliver(tx)).filter((r) => !r.is_liquidation);
    expect(rows).toHaveLength(1);
  });

  it("negative control (old behaviour): the wire request would have been written at full size", async () => {
    const f = classic("partial");
    const wire = enhanced[f.sig].instructions.find((i: any) => i.programId === PROGRAM && i.data.length > 100);
    expect(wire).toBeDefined(); // instruction carries 29,041,225; the row above says 483
  });
});
