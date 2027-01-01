/**
 * A recorded transaction is deleted only when the finalized chain shows that it is not in it. A `null` from getTransaction shows nothing: a node that is behind, or one
 * that lost a piece of its history, answers it, too. The fake below is a chain (blocks with parents) and nodes that see more or less of it.
 */
import http from "node:http";
import { describe, expect, it } from "vitest";
import { PublicKey } from "@solana/web3.js";
import { createApi } from "../../src/lean/api.js";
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
function indexer(rpc: RpcCall, store = new LocalLeanStore(":memory:"), env: Record<string, string> = {}) {
  let now = 1_800_000_000_000;
  const logs: string[] = [];
  const idx = new Indexer({ store, rpc, programs, sources: [DEX], pollMs: 30_000, env, now: () => now, log: (l) => logs.push(l) });
  return { idx, store, logs, pass: async () => { now += 60_000; return idx.pass(); }, purged: () => logs.filter((l) => l.includes("dropped block: purged")) };
}
const sigs = (store: LocalLeanStore) => (store.db.prepare("SELECT tx_signature s FROM trades ORDER BY s").all() as { s: string }[]).map((r) => r.s);
const HISTORY = (): Block[] => [{ slot: 100, sigs: ["a"] }, { slot: 105, sigs: ["b"] }, { slot: 110, sigs: ["c"] }];

/** history read whole, then `view` answers instead */
async function readThen(env: Record<string, string> = {}) {
  const { c, node } = chain(HISTORY());
  const views: { listing: View; tx?: View; blocks: View } = { listing: {}, blocks: {} };
  const listing = node(() => views.listing), tx = node(() => views.tx ?? views.listing), other = node(() => views.blocks);
  const rpc: RpcCall = (method, params) => (method === "getBlock" || method === "getBlocks" ? other : method === "getTransaction" ? tx : listing)(method, params);
  const t = indexer(rpc, new LocalLeanStore(":memory:"), env);
  await t.pass(); await t.pass();
  expect(sigs(t.store)).toEqual(["a", "b", "c"]);
  return { ...t, c, views };
}

describe("a recorded transaction stays unless the finalized chain lacks it", () => {
  it("a node that is behind answers the whole pass: nothing is deleted", async () => {
    const t = await readThen();
    t.views.listing = t.views.blocks = { tip: 100 };
    await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
    expect(t.purged()).toEqual([]);
    t.views.listing = t.views.blocks = {};
    expect(await t.pass()).not.toBeNull();
    expect(t.idx.complete()).toBe(true);
  });

  it("the listing and getTransaction come from a node that is behind, the blocks from one that is not: nothing is deleted", async () => {
    const t = await readThen();
    t.views.listing = { tip: 100 };
    await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
  });

  it("a node that lost an old block (it has the later ones) deletes nothing", async () => {
    const t = await readThen();
    t.views.listing = t.views.blocks = { lost: [105] };
    await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
  });

  it("the same node during a catch-up: nothing is deleted", async () => {
    const t = await readThen();
    t.views.listing = t.views.blocks = { lost: [105] };
    t.store.setMeta("unread", "0"); t.store.catchUp();
    const again = indexer((m, p) => chain(t.c.blocks).node(() => ({ lost: [105] }))(m, p), t.store);
    await again.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
  });

  it("a dropped block (the next block's parent is older) is purged", async () => {
    const t = await readThen();
    t.c.blocks.splice(1, 1); // slot 105 is not on the chain any more
    expect(await t.pass()).not.toBeNull();
    expect(sigs(t.store)).toEqual(["a", "c"]);
    expect(t.store.seen("b")).toBe(false);
  });

  it("the dropped block was the newest one: kept until a later block is finalized, then purged", async () => {
    const t = await readThen();
    t.c.blocks.splice(2, 1); // c is gone; nothing finalized after it yet
    await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
    t.c.blocks.push({ slot: 112, sigs: [] });
    expect(await t.pass()).not.toBeNull();
    expect(sigs(t.store)).toEqual(["a", "b"]);
  });

  it("the slot holds another finalized block, without the transaction: purged", async () => {
    const t = await readThen();
    t.c.blocks[1] = { slot: 105, sigs: ["d"] };
    expect(await t.pass()).not.toBeNull();
    expect(sigs(t.store)).toEqual(["a", "c", "d"]);
  });

  it("a listing that names another slot, while the block of the recorded one holds the transaction: nothing is deleted", async () => {
    const { c, node } = chain(HISTORY());
    let odd = false;
    const rpc = node(() => ({}));
    const t = indexer(async (m, p) => {
      if (odd && m === "getTransaction" && p[0] === "b") return null; // the node with the odd listing does not hand it out either
      const v = await rpc(m, p);
      return odd && m === "getSignaturesForAddress" ? (v as { signature: string; slot: number }[]).map((x) => (x.signature === "b" ? { ...x, slot: 104 } : x)) : v;
    });
    await t.pass(); await t.pass();
    odd = true; await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
    expect(c.blocks).toHaveLength(3);
  });

  it("a transaction that the chain now holds in a later slot is read again there", async () => {
    const t = await readThen();
    t.c.blocks[1] = { slot: 107, sigs: ["b"] };
    expect(await t.pass()).not.toBeNull();
    expect(t.store.seenSlot("b")).toBe(107);
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
  });

  it("a node that cannot answer for blocks deletes nothing, and after the patience it says so", async () => {
    const { c, node } = chain(HISTORY());
    const rpc = node(() => ({}));
    const t = indexer((m, p) => (m === "getBlocks" || m === "getBlock" ? Promise.reject(new Error("Method not found")) : rpc(m, p)), new LocalLeanStore(":memory:"), { LEAN_MAX_FETCH_FAILS: "3", LEAN_GIVE_UP_MS: "0" });
    await t.pass(); await t.pass();
    c.blocks.splice(1, 1);
    for (let i = 0; i < 5; i++) await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
    expect(t.logs.some((l) => l.startsWith("ALARM 1 known signature(s) are not listed"))).toBe(true);
  });
});

describe("a cut listing: counted while it lasts, and remembered until the history was read from its start", () => {
  const QUICK = { LEAN_MAX_FETCH_FAILS: "3", LEAN_GIVE_UP_MS: "0" };
  const catchUp = async (t: Awaited<ReturnType<typeof readThen>>) => { t.store.setMeta("named", "1"); await t.pass(); await t.pass(); }; // what a wallet that became known does

  it("single short listings between good ones do not add up to a gap", async () => {
    const t = await readThen(QUICK);
    for (let i = 0; i < 5; i++) {
      t.views.listing = { lost: [105] }; t.views.tx = {};
      await t.pass();
      t.views.listing = {};
      expect(await t.pass()).not.toBeNull();
    }
    await catchUp(t);
    expect(t.store.cutListings()).toEqual([]);
    expect(t.logs.some((l) => l.startsWith("ALARM"))).toBe(false);
  });

  it("a gap that was given up on stays recorded through a catch-up that reads only to the marks, and goes at a start that reads all", async () => {
    const t = await readThen(QUICK);
    t.c.blocks.push({ slot: 120, sigs: ["d"] });
    t.views.listing = { lost: [100, 105, 110] }; t.views.tx = {}; // the listing ends above what it has shown
    for (let i = 0; i < 4; i++) await t.pass();
    expect(t.store.cutListings()).toContain(`skipped:listing:${DEX}`);
    t.views.listing = {};
    await catchUp(t);
    expect(t.idx.behind).toBe(false);
    expect(t.store.cutListings()).toContain(`skipped:listing:${DEX}`);
    expect(t.store.skipped()).toBeGreaterThan(0);
    const again = indexer(chain(t.c.blocks).node(() => ({})), t.store);
    await again.pass();
    expect(t.store.cutListings()).toEqual([]);
    expect(sigs(t.store)).toEqual(["a", "b", "c", "d"]);
  });
});

// A state entered on one event must not wait for a second one that never comes, and a doubted listing must not stop what it does show from being recorded.
describe("a transaction that was never read does not stay open for good", () => {
  const PATIENCE = { LEAN_MAX_FETCH_FAILS: "3", LEAN_GIVE_UP_MS: "0" };

  it("its block is dropped: forgotten on the chain's proof, without a gap mark", async () => {
    const t = await readThen();
    t.c.blocks.push({ slot: 120, sigs: ["x"] });
    t.views.tx = { lost: [120] };
    await t.pass();
    expect(t.idx.failing).toBe(true);
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 122, sigs: ["y"] }); t.views.tx = {};
    await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c", "y"]);
    expect(t.idx.failing).toBe(false);
    expect(t.idx.complete()).toBe(true);
    expect(t.store.skipped()).toBe(0);
  });

  it("the listing leaves it out but the chain holds it: still counted, then given up with a mark", async () => {
    const t = await readThen(PATIENCE);
    t.c.blocks.push({ slot: 120, sigs: ["x"] });
    t.views.tx = { lost: [120] };
    await t.pass();
    t.c.blocks.push({ slot: 122, sigs: ["y"] });
    t.views.listing = { lost: [120] };
    await t.pass();
    expect(t.idx.failing).toBe(true); // no proof that it is gone
    expect(t.idx.complete()).toBe(false);
    await t.pass(); await t.pass(); await t.pass();
    expect(t.idx.failing).toBe(false);
    expect(t.store.skipped()).toBe(1); // a trade is missing, and the history says so
    expect(t.idx.complete()).toBe(false);
  });
});

describe("a listing that lacks a known signature does not stop new trades", () => {
  it("they are recorded at once; the marks stay, nothing is deleted, and the next whole listing reads them in place", async () => {
    const t = await readThen();
    const mark = t.store.getMeta(`listed:${DEX}`);
    t.views.listing = { lost: [110] }; // the node lost the block of c
    for (const [slot, sig] of [[115, "d"], [116, "e"]] as const) {
      t.c.blocks.push({ slot, sigs: [sig] });
      await t.pass();
      expect(sigs(t.store)).toContain(sig);
      expect(t.idx.lastErr).toContain("lacks");
    }
    expect(sigs(t.store)).toEqual(["a", "b", "c", "d", "e"]);
    expect(t.store.getMeta(`listed:${DEX}`)).toBe(mark);
    expect(t.store.seen("d")).toBe(false); // read ahead: the full order is still owed
    expect(t.purged()).toEqual([]);
    for (let i = 0; i < 6; i++) await t.pass();
    expect(t.idx.complete()).toBe(false);

    t.views.listing = {};
    await t.pass(); await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c", "d", "e"]);
    expect(t.store.seen("d") && t.store.seen("e")).toBe(true);
    expect(t.idx.complete()).toBe(true);
  });
});

describe("a row read ahead or read before is held against the chain like any other", () => {
  const times = (store: LocalLeanStore) => (store.db.prepare("SELECT tx_signature s, created_at t FROM trades ORDER BY s").all() as { s: string; t: string }[]).map((r) => `${r.s} ${r.t}`);
  /** c's block is lost by the node, so the listing is doubted and d is read ahead */
  async function readAheadD() {
    const t = await readThen();
    t.views.listing = { lost: [110] };
    t.c.blocks.push({ slot: 115, sigs: ["d"] });
    await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c", "d"]);
    return t;
  }

  it("read ahead, then its block is dropped: removed once a listing shows it", async () => {
    const t = await readAheadD();
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 117, sigs: [] }, { slot: 119, sigs: ["e"] }); t.views.listing = {};
    await t.pass(); await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c", "e"]);
  });

  it("the same across a restart", async () => {
    const t = await readAheadD();
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 119, sigs: ["e"] });
    const { node } = chain(t.c.blocks);
    const again = indexer(node(() => ({})), t.store);
    await again.pass(); await again.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c", "e"]);
  });

  it("a vault row with no read mark is held against the chain after a restart, too", async () => {
    const t = await readThen();
    t.store.db.prepare("INSERT INTO lp_vault_events (signature, ix_index, row) VALUES ('v', 0, ?)").run(JSON.stringify({ signature: "v", slot: 108 }));
    const { node } = chain(t.c.blocks);
    await indexer(node(() => ({})), t.store).pass();
    expect(t.store.db.prepare("SELECT COUNT(*) n FROM lp_vault_events").get()).toEqual({ n: 0 });
  });

  it("read ahead, then it lands in another slot: it has the time of that slot", async () => {
    const t = await readAheadD();
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 117, sigs: ["d"] }); t.views.listing = {};
    await t.pass(); await t.pass();
    expect(t.store.seenSlot("d")).toBe(117);
    expect(times(t.store).find((r) => r.startsWith("d "))).toBe(`d ${new Date((1_800_000_000 - 1_000 + 117) * 1000).toISOString()}`);
  });

  it("read before, asked again and not answered, then its block is dropped: the row goes with it", async () => {
    const t = await readThen();
    t.store.readAgain("c");
    t.views.tx = { lost: [110] };
    await t.pass();
    expect(t.idx.failing).toBe(true);
    t.c.blocks.splice(2, 1); t.c.blocks.push({ slot: 112, sigs: ["y"] }); t.views.tx = {};
    await t.pass(); await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "y"]);
    expect(t.idx.failing).toBe(false);
  });

  it("never read, then on chain as failed: not waited for any more", async () => {
    const t = await readThen();
    t.c.blocks.push({ slot: 120, sigs: ["x"] });
    t.views.tx = { lost: [120] };
    await t.pass();
    expect(t.idx.failing).toBe(true);
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 122, sigs: ["x"], failed: ["x"] }); t.views.tx = {};
    await t.pass();
    expect(t.idx.failing).toBe(false);
  });

  it("one that is not answered does not hold back newer ones in a read ahead", async () => {
    const t = await readThen();
    t.views.listing = { lost: [110] };
    t.views.tx = { lost: [115] };
    t.c.blocks.push({ slot: 115, sigs: ["d"] }, { slot: 116, sigs: ["e"] });
    await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c", "e"]);
    expect(t.store.seen("e")).toBe(false);
  });
});

describe("a source that answers an empty listing does not hold up the others", () => {
  it("new trades are recorded pass after pass, nothing is deleted, and the history does not say complete", async () => {
    const OTHER = pk(9);
    const { c, node } = chain(HISTORY());
    const inner = node(() => ({}));
    let empty = false;
    // the second source has one signature of its own; later its node has no history of it and answers nothing
    const rpc: RpcCall = async (method, params) => (method === "getSignaturesForAddress" && params[0] === OTHER ? (empty ? [] : [{ signature: "a", slot: 100, err: null }]) : inner(method, params));
    let now = 1_800_000_000_000;
    const store = new LocalLeanStore(":memory:");
    const idx = new Indexer({ store, rpc, programs, sources: [DEX, OTHER], pollMs: 30_000, now: () => now });
    const pass = async () => { now += 60_000; return idx.pass(); };
    await pass(); await pass();
    expect(store.getMeta(`listed:${OTHER}`)).toBe("100");
    empty = true;
    for (const [slot, sig] of [[115, "d"], [116, "e"], [117, "f"]] as const) {
      c.blocks.push({ slot, sigs: [sig] });
      await pass();
      expect(sigs(store)).toContain(sig);
    }
    expect(idx.lastErr).toContain("shown before");
    for (let i = 0; i < 6; i++) await pass();
    expect(sigs(store)).toEqual(["a", "b", "c", "d", "e", "f"]);
    expect(idx.complete()).toBe(false);
  });
});

// A row written outside the in-order pass is watched until the finalized chain has answered for ITS slot. A read mark at another slot says nothing about it.
describe("a row read ahead is not settled by a read mark at another slot", () => {
  const AT = (slot: number) => new Date((1_800_000_000 - 1_000 + slot) * 1000).toISOString();
  const rows = (store: LocalLeanStore) => (store.db.prepare("SELECT tx_signature s, created_at t FROM trades ORDER BY s").all() as { s: string; t: string }[]).map((r) => `${r.s} ${r.t}`);
  /** c's block is lost by the node, so the listing is doubted and d is read ahead at slot 115 */
  async function ahead(env: Record<string, string> = {}) {
    const t = await readThen(env);
    t.views.listing = { lost: [110] };
    t.c.blocks.push({ slot: 115, sigs: ["d"] });
    await t.pass();
    expect(rows(t.store)).toContain(`d ${AT(115)}`);
    return t;
  }
  /** 115 is given up by the chain and d lands again at 117; nothing above 112 is finalized yet, and the listing is whole */
  async function forked(t: Awaited<ReturnType<typeof readThen>>, failed: boolean) {
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 117, sigs: ["d"], ...(failed ? { failed: ["d"] } : {}) });
    t.views.listing = {}; t.views.blocks = { final: 112 };
    await t.pass();
    expect(t.store.seenSlot("d")).toBe(117);
  }
  async function allFinal(t: Awaited<ReturnType<typeof readThen>>) {
    t.views.blocks = {}; t.c.blocks.push({ slot: 200, sigs: ["e"] });
    for (let i = 0; i < 4; i++) await t.pass();
  }

  it("it landed again as failed, before the old slot was finalized: the row goes", async () => {
    const t = await ahead();
    await forked(t, true); await allFinal(t);
    expect(sigs(t.store)).toEqual(["a", "b", "c", "e"]);
    expect(t.idx.complete()).toBe(true);
  });

  it("it landed again in another slot, before the old slot was finalized: the row gets that slot's time", async () => {
    const t = await ahead();
    await forked(t, false); await allFinal(t);
    expect(rows(t.store)).toContain(`d ${AT(117)}`);
    expect(t.idx.complete()).toBe(true);
  });

  it("the same for a row of the Launcher poll, with no doubted listing", async () => {
    const t = await readThen();
    t.c.blocks.push({ slot: 115, sigs: ["d"] }); await t.idx.pass([DEX], true);
    await forked(t, true); await allFinal(t);
    expect(sigs(t.store)).toEqual(["a", "b", "c", "e"]);
  });

  it("a restart between the mark and the chain's answer does not end the watch", async () => {
    const t = await ahead();
    await forked(t, true);
    t.c.blocks.push({ slot: 200, sigs: ["e"] });
    const again = indexer(chain(t.c.blocks).node(() => ({})), t.store);
    for (let i = 0; i < 4; i++) await again.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c", "e"]);
  });

  it("read ahead again after a restart: the row keeps its own slot under watch, not the listed one", async () => {
    const t = await ahead();
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 117, sigs: ["d"] });
    const again = indexer(chain(t.c.blocks).node(() => ({})), t.store);
    await again.idx.pass([DEX], true);
    for (let i = 0; i < 4; i++) await again.pass();
    expect(rows(t.store)).toContain(`d ${AT(117)}`);
  });

  it("given up at the new slot (not answered): the row of the old slot goes, and the gap is told", async () => {
    const t = await ahead({ LEAN_MAX_FETCH_FAILS: "3", LEAN_GIVE_UP_MS: "0" });
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 117, sigs: ["d"] });
    t.views.listing = {}; t.views.tx = { lost: [117] }; t.views.blocks = { final: 112 };
    for (let i = 0; i < 4; i++) await t.pass();
    expect(t.store.seen("d")).toBe(true);
    await allFinal(t);
    for (let i = 0; i < 6; i++) await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c", "e"]);
    expect(t.store.skipped()).toBeGreaterThan(0);
  });

  it("newer trades push it out of the listing before the chain answers: still asked", async () => {
    const t = await ahead();
    await forked(t, true);
    t.c.blocks.push({ slot: 130, sigs: Array.from({ length: 120 }, (_, i) => `n${i}`) });
    await t.pass();
    await allFinal(t);
    expect(sigs(t.store)).not.toContain("d");
  });

  it("a row the chain holds stays when another slot, that the chain gave up, is all the read mark names", async () => {
    const t = await ahead();
    t.c.blocks.splice(3, 1, { slot: 117, sigs: ["d"] }); // a fork that does not last
    t.views.listing = {}; t.views.blocks = { final: 112 };
    await t.pass();
    t.c.blocks.splice(3, 1, { slot: 115, sigs: ["d"] });
    t.views.listing = { lost: [115] }; t.views.blocks = {}; t.c.blocks.push({ slot: 200, sigs: ["e"] });
    await t.pass();
    expect(rows(t.store)).toContain(`d ${AT(115)}`);
    t.views.listing = {};
    for (let i = 0; i < 3; i++) await t.pass();
    expect(rows(t.store)).toContain(`d ${AT(115)}`);
    expect(t.idx.complete()).toBe(true);
  });

  it("more than 64 rows that the chain does not answer for yet do not keep a later one from being asked", async () => {
    const t = await readThen();
    const add = t.store.db.prepare("INSERT INTO lp_vault_events (signature, ix_index, row) VALUES (?, 0, ?)");
    for (let i = 0; i < 70; i++) add.run(`v${100 + i}`, JSON.stringify({ signature: `v${100 + i}`, slot: 900 })); // above all that is finalized
    add.run("z", JSON.stringify({ signature: "z", slot: 108 })); // the chain passed over 108
    const again = indexer(chain(t.c.blocks).node(() => ({})), t.store);
    await again.pass(); await again.pass();
    expect(t.store.db.prepare("SELECT COUNT(*) n FROM lp_vault_events WHERE signature='z'").get()).toEqual({ n: 0 });
    expect(t.store.db.prepare("SELECT COUNT(*) n FROM lp_vault_events").get()).toEqual({ n: 70 });
  });

  it("asked again, listed at a wrong slot and not answered, then left out: the row stays", async () => {
    const t = await readThen();
    t.store.readAgain("c");
    const { c, node } = chain([...t.c.blocks]);
    const real = node(() => ({}));
    let listing: "wrong slot" | "without it" = "wrong slot";
    const again = indexer(async (m, p) => {
      if (m === "getTransaction" && p[0] === "c") return null;
      const v = await real(m, p);
      if (m !== "getSignaturesForAddress") return v;
      const l = v as { signature: string; slot: number }[];
      return listing === "wrong slot" ? l.map((x) => (x.signature === "c" ? { ...x, slot: 113 } : x)) : l.filter((x) => x.signature !== "c");
    }, t.store);
    c.blocks.push({ slot: 115, sigs: [] });
    await again.pass();
    expect(again.idx.failing).toBe(true);
    listing = "without it";
    await again.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
  });
});

it("a pass fetches several transactions at a time (LEAN_FETCH_AHEAD, 8 unless set)", async () => {
  for (const [env, most] of [[{}, 8], [{ LEAN_FETCH_AHEAD: "3" }, 3]] as const) {
    const { node } = chain(Array.from({ length: 30 }, (_, i) => ({ slot: 100 + i, sigs: [`s${i}`] })));
    const real = node(() => ({}));
    let open = 0, top = 0;
    const t = indexer(async (m, p) => {
      if (m !== "getTransaction") return real(m, p);
      top = Math.max(top, ++open);
      await new Promise((r) => setTimeout(r, 1));
      try { return await real(m, p); } finally { open--; }
    }, new LocalLeanStore(":memory:"), env);
    await t.pass();
    expect(top).toBe(most);
    expect(sigs(t.store)).toHaveLength(30);
  }
});

describe("/health names a listing that was taken although it lacked a known signature", () => {
  const QUICK = { LEAN_MAX_FETCH_FAILS: "3", LEAN_GIVE_UP_MS: "0" };
  type T = Awaited<ReturnType<typeof readThen>>;
  /** /health as the API serves it over this indexer and its file, right after its last pass */
  async function health(t: T | ReturnType<typeof indexer>): Promise<any> {
    const srv = http.createServer(createApi({ store: t.store, data: null, indexer: t.idx, coreRules: "rewrite-v1", corsOrigins: ["*"], now: () => t.idx.lastPass }));
    const port = await new Promise<number>((r) => srv.listen(0, "127.0.0.1", () => r((srv.address() as { port: number }).port)));
    try { return await new Promise((resolve) => http.get({ port, host: "127.0.0.1", path: "/health" }, (res) => { let s = ""; res.on("data", (c) => (s += c)); res.on("end", () => resolve(JSON.parse(s))); })); } finally { srv.close(); }
  }
  /** a node without `view` answers the listings (the blocks come from one that has all) until the listing is given up and taken */
  async function givenUp(t: T, view: View = { lost: [105] }) {
    t.views.listing = view; t.views.tx = {};
    for (let i = 0; i < 3; i++) expect(await t.pass()).toBeNull();
    expect(await health(t)).toMatchObject({ listingGaps: 0, listingGap: null });
    expect(await t.pass()).not.toBeNull();
  }
  /** what the 24 h figures and the clear rows read stays as it is without the record */
  const asBefore = async (t: T) => {
    expect(await health(t)).toMatchObject({ status: "ok", skippedSignatures: 0 });
    expect(t.idx.complete()).toBe(true);
    expect([t.store.getMeta("lastSkip"), t.store.skipped(), t.store.cutListings()]).toEqual([null, 0, []]);
  };

  it("given up between two catch-ups: counted and named, with the time; status and figures as they were", async () => {
    const t = await readThen(QUICK);
    await givenUp(t);
    const h = await health(t);
    expect(h.listingGaps).toBe(1);
    expect(h.listingGap).toMatch(/all sources at 20\d\d-\d\d-\d\dT.*rows may be missing/);
    await asBefore(t);
    await t.pass(); await t.pass();
    expect((await health(t)).listingGap).toBe(h.listingGap); // the first time stays
    t.views.listing = {}; await t.pass();
    expect(await health(t)).toMatchObject({ listingGaps: 1 }); // listed again: that shows nothing about what else the short listing left out
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
  });

  it("also when the listing that is taken lacks one the chain is not asked about", async () => {
    const t = await readThen(QUICK);
    t.c.blocks.push({ slot: 2000, sigs: ["z"] });
    await t.pass();
    t.views.listing = { lost: [105] }; t.views.tx = {};
    for (let i = 0; i < 3; i++) expect(await t.pass()).toBeNull();
    t.views.listing = { lost: [100] }; // far below the newest: not a dropped block
    expect(await t.pass()).not.toBeNull();
    expect(await health(t)).toMatchObject({ listingGaps: 1 });
    await asBefore(t);
  });

  it("none is named for a node that keeps less history, or for short listings between good ones", async () => {
    const t = await readThen(QUICK);
    t.c.blocks.push({ slot: 2000, sigs: ["z"] });
    await t.pass();
    t.views.listing = { lost: [100] }; t.views.tx = {};
    for (let i = 0; i < 6; i++) await t.pass();
    for (let i = 0; i < 5; i++) { t.views.listing = { lost: [105] }; await t.pass(); t.views.listing = {}; await t.pass(); }
    expect(await health(t)).toMatchObject({ listingGaps: 0, listingGap: null });
  });

  it("none is named for a listing that only ends early: nothing under what it shows is left out", async () => {
    const t = await readThen(QUICK);
    t.views.listing = t.views.blocks = { tip: 105 }; // a node that stands behind
    for (let i = 0; i < 6; i++) await t.pass();
    expect(t.idx.lastPass).toBeGreaterThan(0);
    expect(t.idx.lastErr).toBe(""); // given up and taken
    expect(await health(t)).toMatchObject({ listingGaps: 0, listingGap: null });
  });

  it("a restart keeps it; a history read whole from its start takes it off", async () => {
    const t = await readThen(QUICK);
    await givenUp(t);
    const whole = chain(t.c.blocks).node(() => ({}));
    const again = indexer(whole, t.store);
    await again.pass();
    expect(again.idx.behind).toBe(false); // the record starts no catch-up
    expect(await health(again)).toMatchObject({ listingGaps: 1 });
    t.store.setMeta("unread", "0"); t.store.catchUp();
    const fromStart = indexer(whole, t.store);
    await fromStart.pass(); await fromStart.pass();
    expect(await health(fromStart)).toMatchObject({ listingGaps: 0, listingGap: null });
  });

  it("given up again at the end of a catch-up from the start: still one, and degraded as such a mark is", async () => {
    const t = await readThen(QUICK);
    await givenUp(t);
    t.store.setMeta("unread", "0"); t.store.catchUp();
    const lacking = indexer(chain(t.c.blocks).node(() => ({ lost: [105] })), t.store, QUICK);
    for (let i = 0; i < 4; i++) await lacking.pass();
    expect(t.store.cutListings()).toEqual(["skipped:listing:all sources"]);
    expect(await health(lacking)).toMatchObject({ listingGaps: 1, status: "degraded", skippedSignatures: 1 });
  });
});
