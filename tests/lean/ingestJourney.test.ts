/**
 * src/lean/ingest.ts end to end over the journey fixture: a fake JSON-RPC that serves the captured transactions exactly the way a
 * validator does (getSignaturesForAddress newest first, ties newest first inside a slot; getTransaction jsonParsed; getMultipleAccounts
 * = the latest captured account bytes) and the recorder with in-memory writers. No pre/post state: the plain-RPC path.
 */
import fs from "node:fs";
import path from "node:path";
import { describe, expect, it, vi } from "vitest";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});

import { ingestLean, programsFromJson, type RpcCall } from "../../src/lean/ingest.js";

const DIR = process.env.M2_JOURNEY_FIXTURE ?? path.join(__dirname, "../fixtures/lean/journey");
const manifest = JSON.parse(fs.readFileSync(path.join(DIR, "manifest.json"), "utf8"));
const facts = JSON.parse(fs.readFileSync(path.join(DIR, "facts.json"), "utf8"));
const programs = programsFromJson(manifest.programs);
const txs: any[] = fs.readFileSync(path.join(DIR, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));

function chainRpc(slotOf: (t: any) => number = (t) => t.slot) {
  const touching = (t: any, program: string) => t.tx.transaction.message.accountKeys.some((k: any) => (k.pubkey ?? k) === program);
  const calls: Array<[string, unknown[]]> = [];
  const rpc: RpcCall = async (method, params) => {
    calls.push([method, params]);
    if (method === "getSignaturesForAddress") {
      const [program, cfg] = params as [string, { limit: number; before?: string }];
      // newest first: slot descending, then the later transaction of the same slot first (file order = execution order)
      const all = txs.map((t, i) => ({ t, i })).filter(({ t }) => touching(t, program)).sort((a, b) => slotOf(b.t) - slotOf(a.t) || b.i - a.i);
      const from = cfg.before ? all.findIndex((x) => x.t.signature === cfg.before) + 1 : 0;
      return all.slice(from, from + cfg.limit).map(({ t }) => ({ signature: t.signature, slot: slotOf(t), err: t.tx.meta.err }));
    }
    if (method === "getTransaction") { const t = txs.find((x) => x.signature === params[0])!; return { ...t.tx, slot: slotOf(t), blockTime: t.blockTime }; }
    if (method === "getMultipleAccounts") {
      return { value: (params[0] as string[]).map((k) => { let d: string | null = null; for (const t of txs) { const s = t.accountStates?.[k]; if (s?.post) d = s.post.data; } return d ? { data: [d, "base64"] } : null; }) };
    }
    throw new Error("unexpected " + method);
  };
  return { rpc, calls };
}

function memDeps() {
  const order: string[] = [];
  const markets: any[] = [], trades: any[] = [], events: any[] = [], status: Array<[string, string]> = [];
  const known = new Set<string>();
  return {
    order, markets, trades, events, status,
    deps: {
      insertMarketRow: vi.fn(async (r: any) => { order.push("market"); markets.push(r); known.add(r.slab_address); return "inserted" as const; }),
      insertTradeRows: vi.fn(async (rows: any[]) => { order.push("trades"); trades.push(...rows); return rows; }),
      insertLeanEvents: vi.fn(async (rows: readonly any[]) => { events.push(...rows); return rows.length; }),
      setMarketStatus: vi.fn(async (slab: string, s: "active" | "unverified") => { order.push("status:" + s); status.push([slab, s]); return known.has(slab); }),
      upsertLpVaultEvents: vi.fn(async () => undefined),
    },
  };
}

describe("ingestLean over the journey (plain RPC, no pre/post state)", () => {
  it("dry: pulls every signature of the configured programs, skips the failed probes, reads no unresolved row-less entry", async () => {
    const { rpc } = chainRpc();
    const rep = await ingestLean({ rpc, programs, dry: true });
    expect(rep.fetchErrors).toEqual([]);
    expect(rep.failedOnChain).toBe(txs.filter((t) => t.tx.meta.err).length);
    expect(rep.trades).toBe(facts.expectedTrades.length);
    expect(rep.markets).toBe(1);
    // an unresolved entry is only ever the documented fee gap of an RC fill; nothing is silently dropped
    expect(rep.unresolved.filter((u) => !u.rowWritten)).toEqual([]);
    expect(rep.unresolved.every((u) => /fee/.test(u.reason))).toBe(true);
    expect(rep.unresolved.length).toBe(facts.expectedTrades.length);
  });

  it("recorder: the market row is written before it is listed, listed exactly once, trades are the real users", async () => {
    const { rpc } = chainRpc();
    const m = memDeps();
    const rep = await ingestLean({ rpc, programs, deps: m.deps as any });
    expect(rep.fetchErrors).toEqual([]);
    expect(m.markets.map((r) => [r.slab_address, r.deployer, r.status])).toEqual([[facts.accounts.market, facts.actors.creator, "unverified"]]);
    expect(m.status).toEqual([[facts.accounts.market, "active"]]);
    expect(m.order.indexOf("status:active")).toBeGreaterThan(m.order.indexOf("market"));
    expect(rep.written.reduce((a, w) => a + w.marketStatusApplied, 0)).toBe(1);
    expect(m.trades.map((t) => [t.trader, t.side, t.size])).toEqual(facts.expectedTrades.map((x: any) => [x.trader, x.side, x.qty]));
    expect(m.events.filter((e) => e.kind === "relay_crank")).toHaveLength(Number(facts.relayFinal.crankCount));
  });

  it("idempotent re-run: a second pass over the same window writes the same events (the writers dedupe on their keys)", async () => {
    const { rpc } = chainRpc();
    const a = memDeps(), b = memDeps();
    await ingestLean({ rpc, programs, deps: a.deps as any });
    await ingestLean({ rpc, programs, deps: b.deps as any });
    const key = (e: any) => `${e.signature}|${e.ix_index}|${e.inner_index}|${e.kind}`;
    expect(new Set(a.events.map(key)).size).toBe(a.events.length);
    expect(a.events.map(key)).toEqual(b.events.map(key));
  });

  it("transactions in the SAME slot are ingested oldest first (a market is created before it is activated)", async () => {
    // the validator batches the launch and the activation into one slot; getSignaturesForAddress lists them newest first
    const same = new Set([facts.launch, facts.activate]);
    const launchSlot = txs.find((t) => t.signature === facts.launch)!.slot;
    const { rpc } = chainRpc((t) => (same.has(t.signature) ? launchSlot : t.slot));
    const m = memDeps();
    const rep = await ingestLean({ rpc, programs, deps: m.deps as any });
    expect(rep.signatures.indexOf(facts.launch)).toBeLessThan(rep.signatures.indexOf(facts.activate));
    expect(m.status).toEqual([[facts.accounts.market, "active"]]);
    expect(rep.written.reduce((a, w) => a + w.marketStatusApplied, 0)).toBe(1);
  });
});
