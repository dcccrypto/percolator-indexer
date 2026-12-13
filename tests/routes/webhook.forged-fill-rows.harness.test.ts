/**
 * Harness (J-20261213-IDX-REPORT-WEBHOOKFORGEDFILLROWS): can a caller of POST /webhook/trades make the indexer
 * store a fill the chain never booked?
 *
 * Unlike webhook.test.ts (chain lookup echoed) and webhook.unverified-payload.test.ts (decoders mocked), this runs
 * the REAL route, the REAL chain lookup (src/lib/webhookChainTx.ts), the REAL SDK tags and the REAL base58/size
 * decoders. Only the DB writers and the RPC connection are faked:
 *  - DB: an in-memory `trades` table keyed like the real unique index (tx_signature, asset_index, leg_index) with
 *    ignoreDuplicates, plus capture of v22_events / log-event / skipped_signatures writes.
 *  - RPC: a fake `getParsedTransactions` that knows a fixed set of "chain" transactions.
 * No request leaves the process.
 */
import { describe, it, expect, vi, beforeAll, beforeEach } from "vitest";
import { createHmac } from "node:crypto";
import { PublicKey } from "@solana/web3.js";
import { signedAs } from "../helpers/signedTx.js";

const h = vi.hoisted(() => ({
  trades: new Map<string, any>(),
  insertCalls: [] as any[][],
  v22Rows: [] as any[],
  logInputs: [] as any[],
  skipped: [] as any[],
  conn: null as any,
}));

vi.mock("@percolatorct/shared", async (orig) => {
  const real = await orig<typeof import("@percolatorct/shared")>();
  const quiet = () => ({ info: () => {}, warn: () => {}, error: () => {}, debug: () => {} });
  return {
    ...real,
    config: { ...real.config, allProgramIds: ["FxfD37s1AZTeWfFQps9Zpebi2dNQ9QSSDtfMKdbsfKrD"], webhookSecret: "harness-secret" },
    createLogger: quiet,
    captureException: () => {},
    withRetry: async (fn: () => Promise<unknown>) => fn(),
    getConnection: () => h.conn,
  };
});

vi.mock("../../src/db/insertTradeRow.js", () => {
  const tradeKey = (r: any) => `${r.tx_signature ?? ""}|${r.asset_index}|${r.leg_index}`;
  return {
    tradeKey,
    insertTradeRow: async () => {},
    // ON CONFLICT (tx_signature, asset_index, leg_index) DO NOTHING, returning the keys written.
    insertTradeRows: async (rows: any[]) => {
      h.insertCalls.push(rows.map((r) => ({ ...r })));
      const out: any[] = [];
      for (const r of rows) {
        const k = tradeKey(r);
        if (h.trades.has(k)) continue;
        h.trades.set(k, { ...r });
        out.push({ tx_signature: r.tx_signature, asset_index: r.asset_index, leg_index: r.leg_index });
      }
      return out;
    },
  };
});

vi.mock("../../src/db/storedLegs.js", async (orig) => {
  const real = await orig<typeof import("../../src/db/storedLegs.js")>();
  const legsOf = (sig: string) =>
    [...h.trades.values()].filter((r) => r.tx_signature === sig).map((r) => ({ slab_address: r.slab_address, asset_index: r.asset_index, leg_index: r.leg_index, trader: r.trader, side: r.side, size: r.size, is_liquidation: r.is_liquidation }));
  return {
    ...real,
    fetchStoredLegs: async (sig: string) => legsOf(sig),
    fetchStoredLegsMany: async (sigs: string[]) => new Map(sigs.map((s) => [s, legsOf(s)])),
  };
});

vi.mock("../../src/db/insertV22Events.js", async (orig) => ({
  ...(await orig<typeof import("../../src/db/insertV22Events.js")>()),
  insertV22Events: async (rows: any[]) => { h.v22Rows.push(...rows); return rows.length; },
}));
vi.mock("../../src/services/v22LogEvents.js", async (orig) => ({
  ...(await orig<typeof import("../../src/services/v22LogEvents.js")>()),
  recordV22LogEvents: async (input: any) => { h.logInputs.push(input); return { status: "ok" }; },
}));
vi.mock("../../src/lib/skippedSignatures.js", async (orig) => ({
  ...(await orig<typeof import("../../src/lib/skippedSignatures.js")>()),
  recordSkippedSignatures: async (rows: any[]) => { h.skipped.push(...rows); },
}));

import { config } from "@percolatorct/shared";
import { IX_TAG } from "@percolatorct/sdk";
import { webhookRoutes } from "../../src/routes/webhook.js";
import { resetChainTxMemo } from "../../src/lib/webhookChainTx.js";

const PROGRAM_ID = "FxfD37s1AZTeWfFQps9Zpebi2dNQ9QSSDtfMKdbsfKrD";
const SLAB = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const SLAB2 = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB";
const TRADER = "So11111111111111111111111111111111111111112";
const ATTACKER = "Stake11111111111111111111111111111111111111";
const SYSTEM = "11111111111111111111111111111111";
const REAL_SIG = "5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW";
const NON_PERC_SIG = "4VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW";
const FORGED_SIG = "3".repeat(88);
const SECRET = "harness-secret";
const CHAIN_SLOT = 7;
const CHAIN_TIME = 1_794_000_000;

// --- wire helpers --------------------------------------------------------------------------------------------------
const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
function b58(bytes: Uint8Array): string {
  let n = 0n;
  for (const b of bytes) n = n * 256n + BigInt(b);
  let s = "";
  while (n > 0n) { s = B58[Number(n % 58n)] + s; n /= 58n; }
  for (const b of bytes) { if (b !== 0) break; s = "1" + s; }
  return s;
}
/** v18 TradeNoCpi wire: tag@0, asset_index u16@33, size i128@43, exec_price u64@59, fee_bps u64@67 (77 bytes). */
function tradeNoCpi(size: bigint, opts: { asset?: number; execPrice?: bigint; feeBps?: bigint } = {}): string {
  const buf = new Uint8Array(77);
  const dv = new DataView(buf.buffer);
  buf[0] = IX_TAG.TradeNoCpi;
  dv.setUint16(33, opts.asset ?? 0, true);
  const u = BigInt.asUintN(128, size);
  dv.setBigUint64(43, u & ((1n << 64n) - 1n), true);
  dv.setBigUint64(51, u >> 64n, true);
  dv.setBigUint64(59, opts.execPrice ?? 0n, true);
  dv.setBigUint64(67, opts.feeBps ?? 0n, true);
  return b58(buf);
}
const REAL_DATA = tradeNoCpi(5_000_000n, { feeBps: 10n });

const pks = new Map<string, PublicKey>();
const pk = (a: string) => pks.get(a) ?? pks.set(a, new PublicKey(a)).get(a)!;

/** getParsedTransactions answer for a wrapper TradeNoCpi the chain booked. */
function chainTrade(trader = TRADER, slab = SLAB, data = REAL_DATA, err: unknown = null): any {
  return {
    slot: CHAIN_SLOT,
    blockTime: CHAIN_TIME,
    transaction: { message: { instructions: [{ programId: pk(PROGRAM_ID), accounts: [pk(trader), pk(trader), pk(slab)], data }] } },
    meta: { err, logMessages: [`Program ${PROGRAM_ID} invoke [1]`, `Program ${PROGRAM_ID} success`], innerInstructions: [] },
  };
}
/** A real transaction that is NOT a Percolator one (a system transfer). */
function chainSystemTransfer(): any {
  return {
    slot: CHAIN_SLOT,
    blockTime: CHAIN_TIME,
    transaction: { message: { instructions: [{ programId: pk(SYSTEM), program: "system", parsed: { type: "transfer", info: {} } }] } },
    meta: { err: null, logMessages: [], innerInstructions: [] },
  };
}

function fakeRpc(chain: Record<string, any>) {
  return {
    getParsedTransactions: vi.fn(async (sigs: string[]) => sigs.map((s) => signedAs(s, chain[s] ?? null))),
    getParsedTransaction: vi.fn(async (s: string) => signedAs(s, chain[s] ?? null)),
    getTransaction: vi.fn(async () => null),
    getSignatureStatuses: vi.fn(async (sigs: string[]) => ({ context: { slot: 1 }, value: sigs.map(() => null) })),
    getAccountInfo: vi.fn(async () => null), // slab mark: unreadable -> price 0 for every NoCpi fill below
    getSlot: vi.fn(async () => 100),
  };
}

type Auth = { authorization?: string; hmac?: string | "valid" };
function post(body: unknown, auth: Auth = { authorization: SECRET }): Request {
  const raw = JSON.stringify(body);
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (auth.authorization !== undefined) headers.authorization = auth.authorization;
  if (auth.hmac !== undefined) headers["x-helius-hmac-sha256"] = auth.hmac === "valid" ? createHmac("sha256", SECRET).update(raw).digest("hex") : auth.hmac;
  return new Request("http://localhost/webhook/trades", { method: "POST", headers, body: raw });
}

function payload(sig: string, opts: { accounts?: string[]; data?: string; slot?: number; timestamp?: number; accountData?: unknown[]; logMessages?: string[]; transactionError?: unknown } = {}): any {
  return {
    signature: sig,
    slot: opts.slot ?? CHAIN_SLOT,
    timestamp: opts.timestamp ?? CHAIN_TIME,
    transactionError: opts.transactionError ?? null,
    instructions: [{ programId: PROGRAM_ID, data: opts.data ?? REAL_DATA, accounts: opts.accounts ?? [TRADER, TRADER, SLAB], innerInstructions: [] }],
    innerInstructions: [],
    accountData: opts.accountData ?? [],
    ...(opts.logMessages ? { logMessages: opts.logMessages } : {}),
  };
}

const stored = () => [...h.trades.values()].map((r) => ({ sig: r.tx_signature, trader: r.trader, slab: r.slab_address, side: r.side, size: r.size, price: r.price, fee: r.fee, asset: r.asset_index, leg: r.leg_index }));

/** One record per attempt, printed at the end for the report. */
const table: Array<Record<string, unknown>> = [];
function record(id: string, authState: string, variant: string, status: number, extra: Record<string, unknown> = {}) {
  table.push({ id, auth: authState, variant, status, rowsWritten: h.trades.size, rows: stored(), insertCalls: h.insertCalls.length, rpcReads: h.conn.getParsedTransactions.mock.calls.length, ...extra });
}

let app: ReturnType<typeof webhookRoutes>;

beforeAll(() => {
  void new Request("http://localhost/", { method: "POST", body: "{}" });
}, 60_000);

beforeEach(() => {
  h.trades.clear();
  h.insertCalls.length = 0;
  h.v22Rows.length = 0;
  h.logInputs.length = 0;
  h.skipped.length = 0;
  h.conn = fakeRpc({ [REAL_SIG]: chainTrade(), [NON_PERC_SIG]: chainSystemTransfer() });
  (config as any).webhookSecret = SECRET;
  resetChainTxMemo();
  app = webhookRoutes({ getMarkets: () => new Map([[SLAB, {}], [SLAB2, {}]]) });
});

describe("baseline: a genuine delivery is written from the chain", () => {
  it("B0 valid auth, real signature, payload == chain -> 1 row", async () => {
    const res = await app.fetch(post([payload(REAL_SIG)]));
    record("B0", "valid static token", "genuine payload (== chain)", res.status);
    expect(res.status).toBe(200);
    expect(stored()).toEqual([{ sig: REAL_SIG, trader: TRADER, slab: SLAB, side: "long", size: "5000000", price: 0, fee: 0, asset: 0, leg: 0 }]);
  });
});

describe("auth gate: nothing is read or written without the secret", () => {
  const cases: Array<[string, string, Auth]> = [
    ["A1", "no auth header", {}],
    ["A2", "wrong static token", { authorization: "harness-secreT" }],
    ["A3", "secret as prefix", { authorization: SECRET + "x" }],
    ["A4", "right token + wrong HMAC header", { authorization: SECRET, hmac: "00".repeat(32) }],
    ["A5", "HMAC header empty + no token", { hmac: "" }],
    ["A6", "Bearer-prefixed token", { authorization: `Bearer ${SECRET}` }],
  ];
  for (const [id, label, auth] of cases) {
    it(`${id} ${label} -> 401, no RPC read, no row`, async () => {
      const res = await app.fetch(post([payload(REAL_SIG), payload(FORGED_SIG)], auth));
      record(id, label, "genuine + forged items", res.status);
      expect(res.status).toBe(401);
      expect(h.conn.getParsedTransactions).not.toHaveBeenCalled();
      expect(h.insertCalls).toHaveLength(0);
      expect(h.skipped).toHaveLength(0);
      expect(h.v22Rows).toHaveLength(0);
    });
  }

  it("A7 valid HMAC header (no Authorization) is accepted", async () => {
    const res = await app.fetch(post([payload(REAL_SIG)], { hmac: "valid" }));
    record("A7", "valid HMAC", "genuine payload", res.status);
    expect(res.status).toBe(200);
    expect(h.trades.size).toBe(1);
  });

  it("A8 secret not configured -> 503, nothing written (fail closed)", async () => {
    (config as any).webhookSecret = "";
    const res = await app.fetch(post([payload(FORGED_SIG)], { authorization: "" }));
    record("A8", "server secret unset", "forged payload", res.status);
    expect(res.status).toBe(503);
    expect(h.insertCalls).toHaveLength(0);
  });

  it("A9 malformed item behind a WRONG token records no skipped_signatures row", async () => {
    const res = await app.fetch(post([{ signature: FORGED_SIG, instructions: "nope" }], { authorization: "bad" }));
    record("A9", "wrong token", "malformed item with signature", res.status, { skippedRows: h.skipped.length });
    expect(res.status).toBe(401);
    expect(h.skipped).toHaveLength(0);
  });
});

describe("valid auth, payload the chain does not confirm", () => {
  it("F1 forged tx body, signature the chain never saw -> no row", async () => {
    const res = await app.fetch(post([payload(FORGED_SIG, { accounts: [ATTACKER, ATTACKER, SLAB], data: tradeNoCpi(10n ** 15n) })]));
    record("F1", "valid", "forged sig + forged body", res.status);
    expect(res.status).toBe(200);
    expect(h.trades.size).toBe(0);
  });

  it("F2 forged Percolator body under a REAL non-Percolator signature (system transfer) -> no row", async () => {
    const res = await app.fetch(post([payload(NON_PERC_SIG, { accounts: [ATTACKER, ATTACKER, SLAB] })]));
    record("F2", "valid", "real non-Percolator sig + forged trade body", res.status);
    expect(res.status).toBe(200);
    expect(h.trades.size).toBe(0);
    expect(h.v22Rows).toHaveLength(0);
  });

  it("F3 real signature, chain says FAILED, payload says success -> no row", async () => {
    h.conn = fakeRpc({ [REAL_SIG]: chainTrade(TRADER, SLAB, REAL_DATA, { InstructionError: [0, { Custom: 1 }] }) });
    const res = await app.fetch(post([payload(REAL_SIG)]));
    record("F3", "valid", "chain-failed tx, payload err=null", res.status);
    expect(h.trades.size).toBe(0);
  });
});

describe("valid auth, real signature with altered fields", () => {
  it("M1 altered instruction data (size x1e5, side flipped, asset 3, fee 9999 bps, exec price set) -> chain values stored", async () => {
    const forgedData = tradeNoCpi(-500_000_000_000n, { asset: 3, feeBps: 9_999n, execPrice: 123_456_000_000n });
    const res = await app.fetch(post([payload(REAL_SIG, { data: forgedData })]));
    record("M1", "valid", "real sig + altered ix data", res.status);
    expect(res.status).toBe(200);
    expect(stored()).toEqual([{ sig: REAL_SIG, trader: TRADER, slab: SLAB, side: "long", size: "5000000", price: 0, fee: 0, asset: 0, leg: 0 }]);
  });

  it("M2 altered accounts (attacker trader, other known slab) -> chain trader/slab stored", async () => {
    const res = await app.fetch(post([payload(REAL_SIG, { accounts: [ATTACKER, ATTACKER, SLAB2] })]));
    record("M2", "valid", "real sig + swapped trader/slab", res.status);
    expect(stored()).toEqual([{ sig: REAL_SIG, trader: TRADER, slab: SLAB, side: "long", size: "5000000", price: 0, fee: 0, asset: 0, leg: 0 }]);
  });

  it("M3 payload adds a SECOND wrapper fill the chain does not have -> only the chain's one fill", async () => {
    const p = payload(REAL_SIG);
    p.instructions.push({ programId: PROGRAM_ID, data: tradeNoCpi(7_000_000_000n), accounts: [ATTACKER, ATTACKER, SLAB], innerInstructions: [] });
    const res = await app.fetch(post([p]));
    record("M3", "valid", "real sig + extra forged fill ix", res.status);
    expect(h.trades.size).toBe(1);
    expect(stored()[0].trader).toBe(TRADER);
  });

  it("M4 injected accountData (forged slab post-state) is not read: price is the RPC/chain one (0 here)", async () => {
    const forgedSlab = Buffer.alloc(4096, 0xff).toString("base64");
    const res = await app.fetch(post([payload(REAL_SIG, { accountData: [{ account: SLAB, data: forgedSlab }] })]));
    record("M4", "valid", "real sig + forged accountData", res.status);
    expect(stored()).toEqual([{ sig: REAL_SIG, trader: TRADER, slab: SLAB, side: "long", size: "5000000", price: 0, fee: 0, asset: 0, leg: 0 }]);
  });

  it("M5 injected logMessages reach the log-event writer only as the CHAIN's logs", async () => {
    const forgedLogs = [`Program ${PROGRAM_ID} invoke [1]`, "Program data: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", `Program ${PROGRAM_ID} success`];
    const res = await app.fetch(post([payload(REAL_SIG, { logMessages: forgedLogs })]));
    record("M5", "valid", "real sig + forged logMessages", res.status, { logWriterSawLogs: h.logInputs.map((i) => i.logMessages) });
    expect(h.logInputs).toHaveLength(1);
    expect(h.logInputs[0].logMessages).toEqual(chainTrade().meta.logMessages);
    expect(h.logInputs[0].slot).toBe(CHAIN_SLOT);
  });
});

describe("valid auth, replay", () => {
  it("R1 replay of a real payload with a new slot/timestamp: 1 row total, chain slot used, no RPC re-read", async () => {
    const r1 = await app.fetch(post([payload(REAL_SIG, { logMessages: [] })]));
    const r2 = await app.fetch(post([payload(REAL_SIG, { slot: 999_999_999, timestamp: 2_000_000_000, logMessages: [] })]));
    record("R1", "valid", "genuine then replay with slot 999,999,999", r2.status, { firstStatus: r1.status, logSlots: h.logInputs.map((i) => i.slot), logTimes: h.logInputs.map((i) => i.blockTimeSec) });
    expect([r1.status, r2.status]).toEqual([200, 200]);
    expect(h.trades.size).toBe(1);
    expect(h.logInputs.map((i) => i.slot)).toEqual([CHAIN_SLOT, CHAIN_SLOT]);
    expect(h.logInputs.map((i) => i.blockTimeSec)).toEqual([CHAIN_TIME, CHAIN_TIME]);
    expect(h.conn.getParsedTransactions).toHaveBeenCalledTimes(1);
  });

  it("R2 first-ever delivery is a replay with a forged slot: row written once, values from chain", async () => {
    const res = await app.fetch(post([payload(REAL_SIG, { slot: 1, timestamp: 1, logMessages: [] })]));
    record("R2", "valid", "real payload, forged slot, never seen before", res.status, { logSlot: h.logInputs[0]?.slot });
    expect(h.trades.size).toBe(1);
    expect(h.logInputs[0].slot).toBe(CHAIN_SLOT);
  });

  it("R3 the same real signature twice in one delivery (one altered) -> 1 row", async () => {
    const res = await app.fetch(post([payload(REAL_SIG), payload(REAL_SIG, { slot: 5, data: tradeNoCpi(9n ** 20n) })]));
    record("R3", "valid", "same sig x2 in one delivery", res.status);
    expect(res.status).toBe(200);
    expect(h.trades.size).toBe(1);
    expect(stored()[0].size).toBe("5000000");
  });

  it("R4 replay after the 30-min memo is gone (fresh lookup) still yields no new row", async () => {
    await app.fetch(post([payload(REAL_SIG)]));
    resetChainTxMemo();
    const res = await app.fetch(post([payload(REAL_SIG, { slot: 123, accounts: [ATTACKER, ATTACKER, SLAB] })]));
    record("R4", "valid", "replay after memo expiry, swapped trader", res.status);
    expect(h.trades.size).toBe(1);
    expect(stored()[0].trader).toBe(TRADER);
  });
});

describe("authenticated side channel (not a fill)", () => {
  it("S1 a malformed item with a made-up signature lands in skipped_signatures (auth required)", async () => {
    const res = await app.fetch(post([{ signature: FORGED_SIG, instructions: "nope" }]));
    record("S1", "valid", "malformed item, made-up sig", res.status, { skippedRows: h.skipped.map((r) => ({ sig: r.signature.slice(0, 8), error: r.error })) });
    expect(h.trades.size).toBe(0);
    expect(h.skipped.map((r) => r.signature)).toEqual([FORGED_SIG]);
  });
});

describe("report", () => {
  it("prints the attempt table", () => {
    if (process.env.HARNESS_TABLE) console.log("HARNESS_TABLE " + JSON.stringify(table));
    expect(table.length).toBeGreaterThan(0);
  });
});
