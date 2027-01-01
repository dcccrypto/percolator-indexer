/**
 * "ok" on /health, and complete(), need a clean pass over every listing that is younger than its limit, with nothing waited for.
 * The real Indexer and API over a fake chain (the one of droppedProof.test.ts) and a fake clock.
 */
import http from "node:http";
import { afterEach, describe, expect, it } from "vitest";
import { PublicKey } from "@solana/web3.js";
import { createApi } from "../../src/lean/api.js";
import { Progress } from "../../src/lean/health.js";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";

process.env.NETWORK ??= "devnet";
const pk = (n: number) => { const b = new Uint8Array(32); b[0] = n; b[31] = 1; return new PublicKey(b).toBase58(); };
const CORE = pk(1), DEX = pk(2), MKT = pk(3), BUYER_PFL = pk(5), SELLER_PFL = pk(6), BUYER = pk(7), SELLER = pk(8);
process.env.PROGRAM_ID ??= CORE;

const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const b58 = (d: Uint8Array) => {
  let n = 0n, zeros = 0, out = "";
  while (zeros < d.length && d[zeros] === 0) zeros++;
  for (const x of d) n = n * 256n + BigInt(x);
  for (; n > 0n; n /= 58n) out = B58[Number(n % 58n)] + out;
  return "1".repeat(zeros) + out;
};
const fill = (() => {
  const d = new Uint8Array(19), v = new DataView(d.buffer);
  d[0] = 11; v.setBigUint64(3, 5_000_000n, true); v.setBigUint64(11, 100_000_000n, true);
  return b58(d);
})();
const response = (sig: string, slot: number) => ({
  slot, blockTime: 1_800_000_000 - 1_000 + slot,
  transaction: { signatures: [sig], message: {
    accountKeys: [DEX, BUYER_PFL, SELLER_PFL, BUYER, SELLER, MKT, CORE].map((pubkey) => ({ pubkey })),
    instructions: [{ programId: CORE, accounts: [DEX, BUYER_PFL, SELLER_PFL, BUYER, SELLER, MKT], data: fill, stackHeight: 1 }],
  } },
  meta: { err: null, innerInstructions: [], logMessages: [], preTokenBalances: [], postTokenBalances: [] },
});

interface Block { slot: number; sigs: string[]; failed?: string[] }
/** what one node sees of the chain: blocks up to `tip` (finalized up to `final`), without those in `lost` */
interface View { tip?: number; final?: number; lost?: number[] }

function chain(blocks: Block[]) {
  const c = { blocks };
  const sorted = () => [...c.blocks].sort((a, b) => a.slot - b.slot);
  const node = (view: () => View): RpcCall => async (method, params) => {
    const v = view(), tip = v.tip ?? Infinity, final = Math.min(v.final ?? Infinity, tip);
    const held = sorted().filter((b) => b.slot <= tip && !v.lost?.includes(b.slot));
    if (method === "getSignaturesForAddress") {
      const [, o] = params as [string, { limit: number; before?: string }];
      let l = held.flatMap((b) => b.sigs.map((signature) => ({ signature, slot: b.slot, err: b.failed?.includes(signature) ? { failed: true } : null }))).reverse();
      if (o.before) { const i = l.findIndex((x) => x.signature === o.before); l = i < 0 ? [] : l.slice(i + 1); }
      return l.slice(0, o.limit);
    }
    if (method === "getTransaction") { const b = held.find((x) => x.sigs.includes(params[0] as string)); return b ? response(params[0] as string, b.slot) : null; }
    if (method === "getBlocks") { const [from, to] = params as [number, number]; return held.map((b) => b.slot).filter((s) => s >= from && s <= Math.min(to, final)); }
    if (method === "getBlock") {
      const slot = params[0] as number, all = sorted(), at = all.findIndex((b) => b.slot === slot);
      if (at < 0 || slot > final || v.lost?.includes(slot)) throw new Error("Slot was skipped, or missing in long-term storage");
      return { parentSlot: at > 0 ? all[at - 1].slot : 0, signatures: all[at].sigs }; // the parent is part of the block: a node with a gap names it all the same
    }
    if (method === "getMultipleAccounts") return { context: { slot: 0 }, value: (params[0] as string[]).map(() => null) };
    if (method === "getRecentPerformanceSamples") return [];
    throw new Error(method);
  };
  return { c, node };
}

const programs = programsFromJson({ core: CORE, dex: DEX, coreRules: "rewrite-v1" });
const LAUNCHER = pk(9), ALL_MARK = "skipped:listing:all sources";
const PATIENCE = { LEAN_MAX_FETCH_FAILS: "3", LEAN_GIVE_UP_MS: "0" };
const short = (): Block[] => [{ slot: 100, sigs: ["a"] }, { slot: 105, sigs: ["b"] }, { slot: 110, sigs: ["c"] }];
/** slots 100 to 299, one transaction each */
const long = (): Block[] => Array.from({ length: 200 }, (_, i) => ({ slot: 100 + i, sigs: [`s${100 + i}`] }));

const servers: http.Server[] = [];
afterEach(() => { for (const s of servers.splice(0)) s.close(); });

/** a history read whole by an indexer with two sources; `view` then changes what the node lists, `tx` what it hands out */
async function readThen(history = short(), env: Record<string, string> = {}) {
  const { c, node } = chain(history);
  const views: { listing: View; tx?: View } = { listing: {} };
  const listing = node(() => views.listing), tx = node(() => views.tx ?? views.listing), whole = node(() => ({}));
  const net = { down: false };
  const rpc: RpcCall = async (method, params) => {
    if (net.down && method === "getSignaturesForAddress") throw new Error("HTTP 429");
    return (method === "getBlock" || method === "getBlocks" ? whole : method === "getTransaction" ? tx : listing)(method, params);
  };
  const store = new LocalLeanStore(":memory:");
  const clock = { t: 1_800_000_000_000 };
  /** a process: an indexer on the store and the API over it */
  const start = async () => {
    const idx = new Indexer({ store, rpc, programs, sources: [DEX, LAUNCHER], pollMs: 30_000, env, now: () => clock.t });
    const progress = new Progress(clock.t), snap = () => [idx.passes, idx.lastSlot, idx.scanned];
    const api = createApi({ store, data: null, indexer: idx, coreRules: "rewrite-v1", corsOrigins: ["*"], now: () => clock.t, health: { startedAt: clock.t, progress, snap, staleMs: 300_000 } });
    const srv = http.createServer(api); servers.push(srv);
    const port = await new Promise<number>((r) => srv.listen(0, "127.0.0.1", () => r((srv.address() as { port: number }).port)));
    const get = (path: string) => new Promise<{ code: number; body: any }>((resolve) => http.get({ port, host: "127.0.0.1", path }, (res) => { let s = ""; res.on("data", (x) => (s += x)); res.on("end", () => resolve({ code: res.statusCode!, body: JSON.parse(s) })); }));
    /** what a reader is told now: /health's status, /ready's code and complete() */
    const told = async () => { clock.t += 600; return [(await get("/health")).body.status, (await get("/ready")).code, idx.complete()]; };
    const pass = async (sources?: string[]) => { clock.t += 60_000; return idx.pass(sources); };
    return { idx, pass, told, get };
  };
  const first = await start();
  await first.pass(); await first.pass();
  expect(await first.told()).toEqual(OK);
  return { ...first, c, views, store, clock, net, start };
}
const OK = ["ok", 200, true], NOT = ["catching-up", 503, false], GAP = ["degraded", 503, false];

describe("a listing taken after its patience although it lacks known signatures", () => {
  it("with newer ones in it: a gap mark, degraded for the day, also when the node is whole again", async () => {
    const t = await readThen(short(), PATIENCE);
    t.views.listing = { lost: [110] };
    t.c.blocks.push({ slot: 115, sigs: ["d"] });
    for (let i = 0; i < 3; i++) expect(await t.pass()).toBeNull();
    expect(await t.pass()).not.toBeNull();
    expect(t.store.cutListings()).toEqual([ALL_MARK]);
    expect(await t.told()).toEqual(GAP);
    t.views.listing = {};
    await t.pass();
    expect(await t.told()).toEqual(GAP);
    t.clock.t += 86_400_000; await t.pass();
    expect(await t.told()).toEqual(OK);
  });

  it("a narrow pass moved the marks on before: the gap mark all the same", async () => {
    const t = await readThen(short(), PATIENCE);
    t.views.listing = { lost: [110] };
    t.c.blocks.push({ slot: 115, sigs: ["d"] });
    await t.pass([DEX]); await t.pass([LAUNCHER]);
    for (let i = 0; i < 3; i++) expect(await t.pass()).toBeNull();
    expect(await t.pass()).not.toBeNull();
    t.views.listing = {};
    await t.pass();
    expect(t.store.cutListings()).toEqual([ALL_MARK]);
    expect(await t.told()).toEqual(GAP);
  });

  it("more than 64 lacking, newer ones in it: the same", async () => {
    const t = await readThen(long(), PATIENCE);
    t.views.listing = { lost: Array.from({ length: 70 }, (_, i) => 220 + i) };
    t.c.blocks.push({ slot: 300, sigs: ["new"] });
    for (let i = 0; i < 3; i++) expect(await t.pass()).toBeNull();
    expect(await t.pass()).not.toBeNull();
    expect(t.store.cutListings()).toEqual([ALL_MARK]);
    expect(await t.told()).toEqual(GAP);
  });
});

describe("a listing that ends more than 64 known signatures back", () => {
  it("is not a good pass, and after its patience still not ok; no mark, and ok again when the node is", async () => {
    const t = await readThen(long(), PATIENCE);
    t.views.listing = { tip: 150 };
    expect(await t.pass()).toBeNull();
    expect(await t.told()).toEqual(NOT);
    await t.pass(); await t.pass();
    expect(await t.pass()).not.toBeNull(); // taken as it is
    expect(await t.told()).toEqual(NOT);
    expect(t.store.skipped()).toBe(0); // it only ends early, nothing later is listed: no mark
    t.c.blocks.push({ slot: 300, sigs: ["new"] });
    t.views.listing = {};
    await t.pass();
    expect(t.store.seen("new")).toBe(true);
    expect(await t.told()).toEqual(OK);
  });

  it("the same with 64 or fewer: after its patience still not ok, and no mark", async () => {
    const t = await readThen(short(), PATIENCE);
    t.views.listing = { tip: 105 };
    for (let i = 0; i < 3; i++) expect(await t.pass()).toBeNull();
    expect(await t.pass()).not.toBeNull();
    expect(await t.told()).toEqual(NOT);
    expect(t.store.skipped()).toBe(0);
    t.views.listing = {};
    await t.pass();
    expect(await t.told()).toEqual(OK);
  });

  it("a node that only keeps less history stays ok", async () => {
    const t = await readThen(long());
    t.views.listing = { lost: Array.from({ length: 150 }, (_, i) => 100 + i) };
    expect(await t.pass()).not.toBeNull();
    expect(await t.told()).toEqual(OK);
  });
});

describe("while something is waited for", () => {
  it("a transaction not handed out yet: not ok until it is read", async () => {
    const t = await readThen();
    t.c.blocks.push({ slot: 120, sigs: ["x"] });
    t.views.tx = { lost: [120] };
    await t.pass();
    expect(await t.told()).toEqual(NOT);
    t.views.tx = {};
    await t.pass();
    expect(await t.told()).toEqual(OK);
  });

  it("a doubted listing before its patience is over: not ok at once", async () => {
    const t = await readThen();
    t.views.listing = { lost: [110] };
    expect(await t.pass()).toBeNull();
    expect(await t.told()).toEqual(NOT);
    t.views.listing = {};
    await t.pass();
    expect(await t.told()).toEqual(OK);
  });

  it("a pass over one source does not stand in for the failed one over all", async () => {
    const t = await readThen();
    t.c.blocks.push({ slot: 120, sigs: ["x"] });
    t.views.tx = { lost: [120] };
    await t.pass();
    t.views.tx = {};
    await t.pass([DEX]);
    expect(t.idx.failing).toBe(false);
    expect(await t.told()).toEqual(NOT);
    await t.pass();
    expect(await t.told()).toEqual(OK);
  });
});

describe("the age of the last pass over every source", () => {
  it("a new process on an old file is not ok before that pass", async () => {
    const t = await readThen();
    t.clock.t += 2 * 86_400_000;
    const again = await t.start();
    expect(await again.told()).toEqual(NOT);
    await again.pass([DEX]);
    expect(await again.told()).toEqual(NOT);
    await again.pass();
    expect(await again.told()).toEqual(OK);
  });

  it("newer passes over one source do not make it younger", async () => {
    const t = await readThen();
    for (let i = 0; i < 6; i++) await t.pass([DEX]);
    expect(await t.told()).toEqual(NOT);
  });

  it("a listing request that fails changes nothing until the limit", async () => {
    const t = await readThen();
    t.net.down = true;
    expect(await t.pass()).toBeNull();
    expect(await t.told()).toEqual(OK);
    for (let i = 0; i < 5; i++) await t.pass();
    expect((await t.told())[2]).toBe(false);
    expect((await t.get("/health")).body.status).not.toBe("ok");
  });
});
