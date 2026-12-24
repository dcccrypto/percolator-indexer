import fs from "node:fs";
import path from "node:path";
import { describe, expect, it, vi } from "vitest";
vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { ingestLean, programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { synthTx, coreIx, coreTrade, key, marketBytes, stateOf, programs as synthPrograms } from "./synth.js";

const DIR = path.join(__dirname, "../fixtures/lean/winddown-devnet");
const manifest = JSON.parse(fs.readFileSync(path.join(DIR, "manifest.json"), "utf8"));
const programs = programsFromJson(manifest.programs);
const txs: any[] = fs.readFileSync(path.join(DIR, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));
const CLOSE_SIG = "237TzJkuFayX4mMnoC43gmLFSoozVrCjfXNoTC6dS21gpt3ABZZej1RTMezZZXuhNq8xxdbkK4YPFvTwSmLrQGgF";
const { market, dex } = manifest;
const realMkt = new Uint8Array(Buffer.from(fs.readFileSync(path.join(DIR, "market-7BYQ.b64"), "utf8"), "base64"));
function clearOnly(sig: string, slot: number) {
  const t = JSON.parse(JSON.stringify(txs[2]));
  t.signature = sig; t.slot = slot;
  t.tx.transaction.message.instructions = (t.tx.transaction.message.instructions as any[]).filter((i) => !(i.programId === manifest.programs.core && i.data === "F"));
  t.tx.meta.innerInstructions = [];
  const lg: string[] = t.tx.meta.logMessages; t.tx.meta.logMessages = [...lg.slice(0, 6), ...lg.slice(8)];
  return t;
}
function rpcOver(all: any[], listed: Record<string, string[]>, failOn?: (m: string, p: any[]) => boolean) {
  const calls: string[] = [];
  const rpc: RpcCall = async (method, params) => {
    calls.push(method);
    if (failOn?.(method, params as any[])) throw new Error("429 Too Many Requests");
    if (method === "getSignaturesForAddress") {
      const sigs = (listed[params[0] as string] ?? []).map((s) => all.find((t) => t.signature === s)!).sort((a, b) => b.slot - a.slot);
      const before = (params[1] as any).before; const lim = (params[1] as any).limit ?? 1000;
      const idx = before ? sigs.findIndex((x) => x.signature === before) : -1;
      return (idx >= 0 ? sigs.slice(idx + 1) : sigs).slice(0, lim).map((t) => ({ signature: t.signature, slot: t.slot, err: null }));
    }
    if (method === "getTransaction") { const t = all.find((x) => x.signature === params[0])!; return { ...t.tx, slot: t.slot, blockTime: t.blockTime }; }
    if (method === "getMultipleAccounts") return { value: (params[0] as string[]).map(() => ({ data: [Buffer.from(realMkt).toString("base64"), "base64"] })) };
    throw new Error("unexpected " + method);
  };
  return { rpc, calls };
}

describe("review578 W1 C1", () => {
  it("C1 the lookback is memoised per market: 2 clears on one market search once", async () => {
    // 120 successful market txs (cranks) between the open and the clears, no StartWindDown
    const filler = Array.from({ length: 120 }, (_, i) => ({ ...txs[1], signature: `Filler${i}`.padEnd(88, "1"), slot: 535364000 + i }));
    const c1 = clearOnly("ClearA".padEnd(88, "1"), 535365336), c2 = clearOnly("ClearB".padEnd(88, "1"), 535365337);
    const all = [txs[0], txs[1], ...filler, c1, c2];
    const store = new LocalLeanStore(":memory:"); store.setMeta("backfilled", "x");
    const { rpc, calls } = rpcOver(all, { [dex]: [txs[0].signature, txs[1].signature, c1.signature, c2.signature], [market]: [txs[1].signature, ...filler.map((f) => f.signature), c1.signature, c2.signature] });
    await ingestLean({ rpc, programs, sourceAddresses: [dex], limit: 100, pageToEnd: true, deps: store.deps(), headState: true, skip: (s) => store.seen(s) });
    const gt = calls.filter((c) => c === "getTransaction").length;
        expect(gt).toBe(4 + 100); // 4 listed + one lookback of 100
  });
  it("C1 no positionContext (CLI path): no lookback at all", async () => {
    const filler = Array.from({ length: 5 }, (_, i) => ({ ...txs[1], signature: `Fill${i}`.padEnd(88, "1"), slot: 535364000 + i }));
    const c1 = clearOnly("ClearA".padEnd(88, "1"), 535365336);
    const all = [txs[0], txs[1], ...filler, c1];
    const store = new LocalLeanStore(":memory:"); store.setMeta("backfilled", "x");
    const { rpc, calls } = rpcOver(all, { [dex]: [txs[0].signature, txs[1].signature, c1.signature], [market]: [txs[1].signature, ...filler.map((f) => f.signature), c1.signature] });
    const { positionContext: _drop, ...deps } = store.deps() as any;
    await ingestLean({ rpc, programs, sourceAddresses: [dex], limit: 100, pageToEnd: true, deps, headState: true });
    expect(calls.filter((c) => c === "getSignaturesForAddress").length).toBe(1); // the listing only, none for the market
  });
  it("W1 head-state post never prices an at-mark trade", () => {
    const M = key("Mkt"), D = key("Dex");
    const t = synthTx([coreIx(13, [D, M, key("PflX")]), coreTrade(0, 5n, 0n, { dex: D, market: M, pflL: key("PflA"), ownerL: key("OwnA"), pflS: key("PflB"), ownerS: key("OwnB") })]);
    const first = decodeLeanTransaction(t, synthPrograms, () => undefined);
    expect(first.trades).toEqual([]); // at mark, no state: unresolved, never in `need`
    expect(first.events.find((e) => e.kind === "dead_leg_cleared")!.detail).toMatchObject({ wind_down: false }); // => ingest.ts:215 puts M in `need`
    const head = decodeLeanTransaction(t, synthPrograms, stateOf({ [M]: { post: marketBytes({ markPrice: 99_000_000n }) } }));
    expect(head.trades).toEqual([]); // post only: stays unresolved
  });
});
