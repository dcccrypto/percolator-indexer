/** src/lean/ingest.ts: signature polling + getTransaction + decoder, over a fake RPC (no network, no database). */
import { describe, expect, it, vi } from "vitest";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});

import { ingestLean, programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { CORE, RC, bytes, coreIx, coreTrade, key, le64, log64, marketBytes, programs, synthTx, type SynthIx } from "./synth.js";

const ALPHA = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
function b58(b: Uint8Array): string {
  let z = 0;
  while (z < b.length && b[z] === 0) z++;
  let n = 0n;
  for (const x of b) n = (n << 8n) | BigInt(x);
  let s = "";
  while (n > 0n) { s = ALPHA[Number(n % 58n)] + s; n /= 58n; }
  return "1".repeat(z) + s;
}
/** the jsonParsed shape of `getTransaction` for a synthetic instruction list */
function parsedResp(ixs: SynthIx[], slot: number) {
  const tx = synthTx(ixs);
  const keys = new Set<string>([key("Payer")]);
  for (const x of ixs) { x.accounts.forEach((k) => keys.add(k)); keys.add(x.program); }
  const mk = (x: SynthIx) => ({ programId: x.program, accounts: x.accounts, data: b58(x.data), stackHeight: x.depth });
  const top = ixs.filter((x) => x.depth === 1);
  const inner: Array<{ index: number; instructions: unknown[] }> = [];
  let t = -1;
  for (const x of ixs) {
    if (x.depth === 1) t++;
    else {
      let g = inner.find((i) => i.index === t);
      if (!g) inner.push((g = { index: t, instructions: [] }));
      g.instructions.push(mk(x));
    }
  }
  return {
    slot, blockTime: 1_800_000_000,
    transaction: { message: { accountKeys: [...keys].map((k, i) => ({ pubkey: k, signer: i === 0 })), instructions: top.map(mk) } },
    meta: { err: null, logMessages: tx.logs, innerInstructions: inner, preTokenBalances: [], postTokenBalances: [] },
  };
}

const cfg = key("RcCfg"), dex = key("Dex"), mkt = key("Mkt"), lp = key("LpPfl"), rxL = key("RxL"), rxS = key("RxS"), rcPda = key("RcPda");
const takerPfl = key("TakerPfl"), takerOwner = key("TakerOwner");
const rcTrade = (): SynthIx[] => [
  { program: RC, depth: 1, accounts: [cfg, CORE, dex, mkt, lp, rxL, rxS, rcPda, takerPfl, takerOwner, key("TakerRec"), key("Sys")], data: bytes(24, [1, 1, 0, 0], [0, 0, 0, 0], le64(2_000_000n), le64(0n)), logs: [log64(152, 1, 2, 3, 4), log64(152, 2_000_000, 30_000_000, 0, 1)] },
  coreTrade(4, 2_000_000n, 30_000_000n, { pflL: takerPfl, ownerL: takerOwner, pflS: lp, ownerS: rcPda }, 2),
];
const twm: SynthIx[] = [coreIx(23, [dex, takerPfl, takerOwner, lp, key("Matcher"), key("Ctx"), mkt], [1, 0, 1, ...le64(5n), ...le64(0n)])];

function fakeRpc(txs: Record<string, { ixs: SynthIx[]; slot: number; err?: unknown }>, extra: Partial<Record<string, (p: unknown[]) => unknown>> = {}) {
  const calls: Array<[string, unknown[]]> = [];
  const rpc: RpcCall = async (method, params) => {
    calls.push([method, params]);
    if (extra[method]) return extra[method]!(params);
    if (method === "getSignaturesForAddress") {
      const { until } = params[1] as { until?: string };
      const all = Object.entries(txs).map(([signature, t]) => ({ signature, slot: t.slot, err: t.err ?? null })).sort((a, b) => b.slot - a.slot);
      const idx = until ? all.findIndex((x) => x.signature === until) : -1;
      return params[0] === CORE || params[0] === RC ? (idx >= 0 ? all.slice(0, idx) : all) : [];
    }
    if (method === "getTransaction") return parsedResp(txs[params[0] as string].ixs, txs[params[0] as string].slot);
    if (method === "getMultipleAccounts") return { value: (params[0] as string[]).map(() => ({ data: [Buffer.from(marketBytes({ tradeFeeBps: 10n })).toString("base64"), "base64"] })) };
    throw new Error("unexpected " + method);
  };
  return { rpc, calls };
}

describe("ingestLean (fake RPC)", () => {
  it("dry run: RC trade decodes with NO pre/post state; the fee falls back to the market's current tradeFeeBps", async () => {
    const { rpc, calls } = fakeRpc({ sigA: { ixs: rcTrade(), slot: 10 } });
    const seen: string[] = [];
    const rep = await ingestLean({ rpc, programs, dry: true, onDecoded: (d) => seen.push(d.trades[0]?.trader ?? "-") });
    expect(seen).toEqual([takerOwner]);
    expect(rep).toMatchObject({ trades: 1, signatures: ["sigA"], newest: "sigA" });
    expect(rep.unresolved.filter((u) => !u.rowWritten)).toEqual([]);
    expect(calls.some(([m]) => m === "getMultipleAccounts")).toBe(true);
    expect(calls.find(([m]) => m === "getTransaction")![1][1]).toMatchObject({ encoding: "jsonParsed", maxSupportedTransactionVersion: 1 });
  });

  it("--no-head-state: the fee stays a flagged 0", async () => {
    const { rpc } = fakeRpc({ sigA: { ixs: rcTrade(), slot: 10 } });
    const rows: number[] = [];
    const rep = await ingestLean({ rpc, programs, dry: true, headState: false, onDecoded: (d) => rows.push(d.trades[0].fee) });
    expect(rows).toEqual([0]);
    expect(rep.unresolved.some((u) => u.rowWritten && u.reason.includes("fee"))).toBe(true);
  });

  it("Core TradeWithMatcher needs the matcher ctx state: reported unresolved, never guessed", async () => {
    const { rpc } = fakeRpc({ sigT: { ixs: twm, slot: 11 } });
    const rep = await ingestLean({ rpc, programs, dry: true, headState: false });
    expect(rep.trades).toBe(0);
    expect(rep.unresolved.map((u) => u.op)).toContain("TradeWithMatcher");
  });

  it("since + oldest-first order + failed transactions skipped", async () => {
    const { rpc, calls } = fakeRpc({
      s1: { ixs: rcTrade(), slot: 5 }, s2: { ixs: rcTrade(), slot: 7 }, s3: { ixs: rcTrade(), slot: 9, err: { InstructionError: [0, "x"] } }, s4: { ixs: rcTrade(), slot: 8 },
    });
    const rep = await ingestLean({ rpc, programs, dry: true, headState: false, since: "s1" });
    expect(rep.signatures).toEqual(["s2", "s4", "s3"]);
    expect(rep.failedOnChain).toBe(1);
    expect(rep.trades).toBe(2);
    expect(calls.filter(([m]) => m === "getTransaction")).toHaveLength(2);
  });

  it("write mode goes through the recorder; dry mode never touches the writers", async () => {
    const deps = {
      insertMarketRow: vi.fn(async () => "inserted" as const),
      insertTradeRows: vi.fn(async (r: unknown[]) => r),
      insertLeanEvents: vi.fn(async (r: readonly unknown[]) => r.length),
      upsertLpVaultEvents: vi.fn(async () => undefined),
    };
    const { rpc } = fakeRpc({ sigA: { ixs: rcTrade(), slot: 10 } });
    await ingestLean({ rpc, programs, dry: true, deps: deps as any, headState: false });
    expect(deps.insertTradeRows).not.toHaveBeenCalled();
    const rep = await ingestLean({ rpc, programs, deps: deps as any, headState: false });
    expect(deps.insertTradeRows).toHaveBeenCalledTimes(1);
    expect(rep.written[0].tradesWritten).toBe(1);
  });

  it("a null getTransaction is a reported fetch error, not a crash", async () => {
    const { rpc } = fakeRpc({ sigA: { ixs: rcTrade(), slot: 10 } }, { getTransaction: () => null });
    const rep = await ingestLean({ rpc, programs, dry: true });
    expect(rep.fetchErrors).toHaveLength(1);
  });
});

describe("programsFromJson", () => {
  it("reads the per-module arrays; core is required", () => {
    const p = programsFromJson({ core: ["A"], riskController: ["B"], launcher: "C" });
    expect([[...p.core], [...p.riskController!], [...p.launcher!]]).toEqual([["A"], ["B"], ["C"]]);
    expect(() => programsFromJson({ vault: ["V"] })).toThrow("core");
    expect(() => programsFromJson({ core: [1] })).toThrow("array of base58");
  });

  it("stopOnFetchError: stops at the first transaction it cannot fetch, so nothing newer is recorded ahead of it", async () => {
    const { rpc } = fakeRpc({ s1: { ixs: rcTrade(), slot: 5 }, s2: { ixs: rcTrade(), slot: 7 }, s3: { ixs: rcTrade(), slot: 9 } },
      { getTransaction: (() => { let n = 0; return (p: unknown[]) => { if (p[0] === "s2") throw new Error("429"); n++; return parsedResp(rcTrade(), 5); }; })() });
    const done: string[] = [];
    const rep = await ingestLean({ rpc, programs, dry: true, headState: false, stopOnFetchError: true, onDecoded: (_d, i) => done.push(i.signature) });
    expect(done).toEqual(["s1"]);
    expect(rep.fetchErrors.map((f) => f.signature)).toEqual(["s2"]);
  });

  it("fetchAhead overlaps the getTransaction calls (at most `fetchAhead` in flight) but records oldest first and one at a time; the result equals the sequential pass", async () => {
    const txs: Record<string, { ixs: SynthIx[]; slot: number }> = {};
    for (let i = 1; i <= 12; i++) txs[`s${String(i).padStart(2, "0")}`] = { ixs: rcTrade(), slot: 5 + i };
    const run = async (fetchAhead?: number) => {
      let inflight = 0, maxIn = 0, recording = 0, maxRec = 0;
      const { rpc } = fakeRpc(txs, { getTransaction: async (p: unknown[]) => { inflight++; maxIn = Math.max(maxIn, inflight); await new Promise((r) => setTimeout(r, 10)); inflight--; return parsedResp(txs[p[0] as string].ixs, txs[p[0] as string].slot); } });
      const done: string[] = [];
      const rep = await ingestLean({ rpc, programs, dry: true, headState: false, ...(fetchAhead ? { fetchAhead } : {}), onDecoded: async (_d, i) => { recording++; maxRec = Math.max(maxRec, recording); done.push(i.signature); recording--; } });
      return { done, maxIn, maxRec, rep };
    };
    const seq = await run(), par = await run(4);
    expect(seq.maxIn).toBe(1);
    expect(par.maxIn).toBe(4);
    expect(par.maxRec).toBe(1);
    expect(par.done).toEqual(seq.done);
    expect(par.done).toEqual(Object.keys(txs));
    expect(par.rep.signatures).toEqual(seq.rep.signatures); expect(par.rep.trades).toBe(seq.rep.trades); expect(par.rep.events).toBe(seq.rep.events);
  });

  it("fetchAhead + stopOnFetchError: a transaction that fails to load stops the pass; nothing newer is recorded, and the prefetched ones are dropped without an unhandled rejection", async () => {
    const unhandled: unknown[] = []; const on = (e: unknown) => unhandled.push(e); process.on("unhandledRejection", on);
    const txs: Record<string, { ixs: SynthIx[]; slot: number }> = {};
    for (let i = 1; i <= 8; i++) txs[`t${i}`] = { ixs: rcTrade(), slot: 5 + i };
    const { rpc } = fakeRpc(txs, { getTransaction: async (p: unknown[]) => { await new Promise((r) => setTimeout(r, 5)); if (p[0] === "t3" || p[0] === "t5") throw new Error("429"); return parsedResp(rcTrade(), 5); } });
    const done: string[] = [];
    const rep = await ingestLean({ rpc, programs, dry: true, headState: false, fetchAhead: 4, stopOnFetchError: true, onDecoded: (_d, i) => done.push(i.signature) });
    await new Promise((r) => setTimeout(r, 30)); process.off("unhandledRejection", on);
    expect(done).toEqual(["t1", "t2"]);
    expect(rep.fetchErrors.map((f) => f.signature)).toEqual(["t3"]);
    expect(unhandled).toEqual([]);
  });

  it("fetchAhead without stopOnFetchError: every failed fetch is reported, the others are still recorded in order", async () => {
    const txs: Record<string, { ixs: SynthIx[]; slot: number }> = {};
    for (let i = 1; i <= 6; i++) txs[`u${i}`] = { ixs: rcTrade(), slot: 5 + i };
    const { rpc } = fakeRpc(txs, { getTransaction: async (p: unknown[]) => { if (p[0] === "u2" || p[0] === "u4") throw new Error("boom"); return parsedResp(rcTrade(), 5); } });
    const done: string[] = [];
    const rep = await ingestLean({ rpc, programs, dry: true, headState: false, fetchAhead: 3, onDecoded: (_d, i) => done.push(i.signature) });
    expect(done).toEqual(["u1", "u3", "u5", "u6"]);
    expect(rep.fetchErrors.map((f) => f.signature)).toEqual(["u2", "u4"]);
  });

  it("failed-on-chain signatures are handed to onFailedOnChain (so they are marked seen)", async () => {
    const { rpc } = fakeRpc({ s1: { ixs: rcTrade(), slot: 5, err: { InstructionError: [0, "x"] } } });
    const failed: string[] = [];
    await ingestLean({ rpc, programs, dry: true, headState: false, onFailedOnChain: (sig) => failed.push(sig) });
    expect(failed).toEqual(["s1"]);
  });

  it("more signatures than one page: pages back until a seen signature (or to the end with pageToEnd), and says truncated when maxPages runs out first", async () => {
    const all = Array.from({ length: 25 }, (_, i) => ({ signature: `n${String(i).padStart(2, "0")}`, slot: 100 - i, err: null })); // newest first
    const rpc: RpcCall = async (method, params) => {
      if (method === "getSignaturesForAddress") {
        if (params[0] !== CORE) return [];
        const { before, limit } = params[1] as { before?: string; limit: number };
        const start = before ? all.findIndex((x) => x.signature === before) + 1 : 0;
        return all.slice(start, start + limit);
      }
      if (method === "getTransaction") return parsedResp(rcTrade(), 5);
      throw new Error("unexpected " + method);
    };
    const seen = new Set<string>();
    const run = (maxPages: number, pageToEnd = false) => ingestLean({ pageToEnd, rpc, programs, sourceAddresses: [CORE], dry: true, headState: false, limit: 10, maxPages, skip: (x) => seen.has(x), onDecoded: (_d, i) => seen.add(i.signature) });
    const a = await run(2);
    expect(a.truncated).toBe(true);
    expect(a.signatures).toHaveLength(20);
    const stuck = await run(5); // without pageToEnd the seen newest page hides the older ones: this is why the service switches to pageToEnd after a cut-short pass
    expect(stuck.signatures).toHaveLength(0);
    const b = await run(5, true);
    expect(b.signatures).toHaveLength(5);
    expect(b.truncated).toBe(false);
    expect(seen.size).toBe(25);
  });

  it("abortIfTruncated: a cut-short listing records nothing (the older gap would otherwise hide under the newest window)", async () => {
    const all = Array.from({ length: 25 }, (_, i) => ({ signature: `n${String(i).padStart(2, "0")}`, slot: 100 - i, err: null }));
    const rpc: RpcCall = async (method, params) => {
      if (method === "getSignaturesForAddress") { if (params[0] !== CORE) return []; const { before, limit } = params[1] as { before?: string; limit: number }; const st = before ? all.findIndex((x) => x.signature === before) + 1 : 0; return all.slice(st, st + limit); }
      if (method === "getTransaction") return parsedResp(rcTrade(), 5);
      throw new Error("unexpected " + method);
    };
    const done: string[] = [];
    const rep = await ingestLean({ rpc, programs, sourceAddresses: [CORE], dry: true, headState: false, limit: 10, maxPages: 2, abortIfTruncated: true, onDecoded: (_d, i) => done.push(i.signature) });
    expect(rep.truncated).toBe(true);
    expect(done).toEqual([]);
  });
});
