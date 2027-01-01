/** Row numbers of the stream and rows held against the finalized chain. The chain is a fake: blocks with parents, and a node that may lack some. */
import { describe, expect, it, vi } from "vitest";
import { PublicKey } from "@solana/web3.js";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});

import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { StreamHub } from "../../src/lean/stream.js";

process.env.NETWORK ??= "devnet";
const pk = (n: number) => { const b = new Uint8Array(32); b[0] = n; b[31] = 1; return new PublicKey(b).toBase58(); };
const CORE = pk(1), DEX = pk(2), MKT = pk(3), BUYER_PFL = pk(5), SELLER_PFL = pk(6), BUYER = pk(7), SELLER = pk(8);
process.env.PROGRAM_ID ??= CORE;
const programs = programsFromJson({ core: CORE, dex: DEX, coreRules: "rewrite-v1" });

const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const b58 = (d: Uint8Array) => {
  let n = 0n, zeros = 0, out = "";
  while (zeros < d.length && d[zeros] === 0) zeros++;
  for (const x of d) n = n * 256n + BigInt(x);
  for (; n > 0n; n /= 58n) out = B58[Number(n % 58n)] + out;
  return "1".repeat(zeros) + out;
};
const FILL = (() => { const d = new Uint8Array(19), v = new DataView(d.buffer); d[0] = 11; v.setBigUint64(3, 5_000_000n, true); v.setBigUint64(11, 100_000_000n, true); return b58(d); })();
const fillIx = { programId: CORE, accounts: [DEX, BUYER_PFL, SELLER_PFL, BUYER, SELLER, MKT], data: FILL, stackHeight: 1 };
const clearIx = { programId: CORE, accounts: [MKT, BUYER_PFL], data: b58(new Uint8Array([13])), stackHeight: 1 };
const AT = (slot: number) => new Date((1_800_000_000 - 1_000 + slot) * 1000).toISOString();

interface Block { slot: number; sigs: string[] }
/** a node that lacks the blocks in `lost` still gets the parent of each block it has right */
function chain(blocks: Block[], ixs: Record<string, unknown[]> = {}) {
  const view = { lost: [] as number[], untold: [] as string[], unlisted: [] as string[] };
  const sorted = () => [...blocks].sort((a, b) => a.slot - b.slot);
  const rpc: RpcCall = async (method, params) => {
    const held = sorted().filter((b) => !view.lost.includes(b.slot));
    if (method === "getSignaturesForAddress") return held.flatMap((b) => b.sigs.filter((x) => !view.unlisted.includes(x)).map((signature) => ({ signature, slot: b.slot, err: null }))).reverse();
    if (method === "getTransaction") {
      const sig = params[0] as string, b = held.find((x) => x.sigs.includes(sig));
      return b && !view.untold.includes(sig) ? { slot: b.slot, blockTime: 1_800_000_000 - 1_000 + b.slot, transaction: { signatures: [sig], message: { accountKeys: [DEX, BUYER_PFL, SELLER_PFL, BUYER, SELLER, MKT, CORE].map((pubkey) => ({ pubkey })), instructions: ixs[sig] ?? [fillIx] } }, meta: { err: null, innerInstructions: [], logMessages: [], preTokenBalances: [], postTokenBalances: [] } } : null;
    }
    if (method === "getBlocks") { const [from, to] = params as [number, number]; return held.map((b) => b.slot).filter((s) => s >= from && s <= to); }
    if (method === "getBlock") {
      const all = sorted(), at = all.findIndex((b) => b.slot === params[0]);
      if (at < 0 || view.lost.includes(params[0] as number)) throw new Error("Slot was skipped, or missing in long-term storage");
      return { parentSlot: at > 0 ? all[at - 1].slot : 0, signatures: all[at].sigs };
    }
    if (method === "getMultipleAccounts") return { context: { slot: 0 }, value: (params[0] as string[]).map(() => null) };
    if (method === "getRecentPerformanceSamples") return [];
    throw new Error(method);
  };
  return { blocks, rpc, view };
}
function indexer(rpc: RpcCall, store = new LocalLeanStore(":memory:"), env: Record<string, string> = {}) {
  let now = 1_800_000_000_000;
  const idx = new Indexer({ store, rpc, programs, sources: [DEX], pollMs: 30_000, env, now: () => now });
  return { idx, store, later: (ms: number) => { now += ms; }, pass: async () => { now += 60_000; return idx.pass(); } };
}
const sigs = (store: LocalLeanStore) => (store.db.prepare("SELECT tx_signature s FROM trades ORDER BY s").all() as { s: string }[]).map((r) => r.s);
const times = (store: LocalLeanStore) => (store.db.prepare("SELECT tx_signature s, created_at t FROM trades ORDER BY s").all() as { s: string; t: string }[]).map((r) => `${r.s} ${r.t}`);
const HISTORY = (): Block[] => [{ slot: 100, sigs: ["a"] }, { slot: 105, sigs: ["b"] }, { slot: 110, sigs: ["c"] }];
async function readThen(env: Record<string, string> = {}) {
  const c = chain(HISTORY()), t = indexer(c.rpc, new LocalLeanStore(":memory:"), env);
  await t.pass(); await t.pass();
  expect(sigs(t.store)).toEqual(["a", "b", "c"]);
  return { ...t, c };
}

// ---------------------------------------------------------------- row numbers
const trade = (sig: string) => ({ tx_signature: sig, leg_index: 0, slab_address: MKT, trader: BUYER, side: "long", size: "1", price: 1, fee: 0, is_liquidation: false, created_at: "2027-01-01T00:00:00.000Z" }) as never;
const market = (slab: string) => ({ slab_address: slab, status: "active" }) as never;
function reader(hub: StreamHub, lastId?: string) {
  const got: { event: string; id: string; data: any }[] = [];
  const res = { writeHead() {}, writableLength: 0, end() {}, destroy() {}, write(text: string) {
    const event = /^event: (\S+)$/m.exec(text)?.[1], data = /^data: (.*)$/m.exec(text)?.[1];
    if (event && data) got.push({ event, id: /^id: (\S+)$/m.exec(text)?.[1] ?? "", data: JSON.parse(data) });
  } };
  hub.attach({ headers: lastId ? { "last-event-id": lastId } : {}, socket: { setTimeout() {}, setNoDelay() {} }, on() {} } as never, res as never, new URLSearchParams());
  return { got, trades: () => got.filter((m) => m.event === "trade").map((m) => m.data.tx_signature), markets: () => got.filter((m) => m.event === "market").map((m) => m.data.slab_address) };
}
const add = async (store: LocalLeanStore, hub: StreamHub, ...list: string[]) => { await store.deps().insertTradeRows(list.map(trade)); hub.pump(); };

describe("stream row numbers", () => {
  it("numbers 1: newest row removed, then another, to a connected reader", async () => {
    const store = new LocalLeanStore(":memory:"), hub = new StreamHub(store, null);
    const r = reader(hub);
    await add(store, hub, "a", "b");
    store.dropTransaction("b"); await add(store, hub, "c");
    expect(r.trades()).toEqual(["a", "b", "c"]);
  });

  it("numbers 2: a reader that comes back with its id", async () => {
    const store = new LocalLeanStore(":memory:"), hub = new StreamHub(store, null);
    const r = reader(hub);
    await add(store, hub, "a", "b");
    const id = r.got.filter((m) => m.event === "trade").at(-1)!.id;
    store.dropTransaction("b"); await add(store, hub, "c");
    expect(reader(hub, id).trades()).toEqual(["c"]);
  });

  it("numbers 3: the indexer restarts between the removal and the next row", async () => {
    const store = new LocalLeanStore(":memory:"), hub = new StreamHub(store, null);
    const r = reader(hub);
    await add(store, hub, "a", "b");
    const id = r.got.filter((m) => m.event === "trade").at(-1)!.id;
    store.dropTransaction("b");
    const again = new StreamHub(store, null), back = reader(again, id);
    expect(back.got.some((m) => m.event === "reset")).toBe(false);
    await add(store, again, "c");
    expect(back.trades()).toEqual(["c"]);
  });

  it("numbers 4: markets", async () => {
    const store = new LocalLeanStore(":memory:"), hub = new StreamHub(store, null), r = reader(hub), d = store.deps();
    await d.insertMarketRow(market("m1")); await d.insertMarketRow(market("m2")); hub.pump();
    await d.insertLeanEvents([{ signature: "s", ix_index: 0, inner_index: -1, kind: "market_created", slab_address: "m2", actor: null, subject: null, amount: null, detail: {}, slot: 1, block_time: null } as never]);
    store.dropTransaction("s");
    await d.insertMarketRow(market("m3")); hub.pump();
    expect(r.markets()).toEqual(["m1", "m2", "m3"]);
  });

  it("numbers 5: statements without a number, as an earlier version runs them, on the same file", async () => {
    const store = new LocalLeanStore(":memory:");
    await store.deps().insertTradeRows([trade("a"), trade("b")]);
    store.db.exec("DELETE FROM trades WHERE tx_signature='b'");
    await store.deps().insertTradeRows([trade("c")]);
    expect(store.db.prepare("SELECT rowid n FROM trades WHERE tx_signature='c'").get()).toEqual({ n: 3 });
  });
});

// ---------------------------------------------------------------- rows held against the finalized chain
describe("rows and the finalized chain", () => {
  /** d is read ahead at 115, the chain passes over 115, and the node lacks the block that would show it */
  async function unanswered() {
    const t = await readThen();
    t.c.blocks.push({ slot: 115, sigs: ["d"] }); await t.idx.pass([DEX], true);
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 117, sigs: [] }, { slot: 119, sigs: ["e"] }); t.c.view.lost = [117];
    await t.pass();
    return t;
  }

  it("held 1: no answer for longer than the patience: complete() is false until the chain answers", async () => {
    const t = await unanswered();
    expect(t.idx.complete()).toBe(true); // an answer may still be on its way
    for (let i = 0; i < 11; i++) await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c", "d", "e"]); // nothing goes without the chain's word
    expect(t.idx.complete()).toBe(false);
    t.c.view.lost = [];
    await t.pass(); await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c", "e"]);
    expect(t.idx.complete()).toBe(true);
  });

  it("held 1c: a day after the block time of the row, complete() is true again, also after a restart; the row stays", async () => {
    const t = await unanswered();
    for (let i = 0; i < 11; i++) await t.pass();
    expect(t.idx.complete()).toBe(false);
    t.later(86_400_000); await t.pass();
    expect(t.idx.complete()).toBe(true);
    const again = indexer(t.c.rpc, t.store); again.later(86_400_000);
    for (let i = 0; i < 12; i++) await again.pass();
    expect(again.idx.complete()).toBe(true);
    expect(sigs(t.store)).toEqual(["a", "b", "c", "d", "e"]);
  });

  it("held 1b: the same for a row that the chain moved to another slot, where it was read again", async () => {
    const t = await readThen();
    t.c.blocks.push({ slot: 115, sigs: ["d"] }); await t.idx.pass([DEX], true);
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 117, sigs: [] }, { slot: 119, sigs: ["d"] }); t.c.view.lost = [117];
    for (let i = 0; i < 13; i++) await t.pass();
    expect(t.store.seenSlot("d")).toBe(119);
    expect(t.idx.complete()).toBe(false);
    t.c.view.lost = [];
    for (let i = 0; i < 3; i++) await t.pass();
    expect(times(t.store).find((r) => r.startsWith("d "))).toBe(`d ${AT(119)}`);
    expect(t.idx.complete()).toBe(true);
  });

  it("held 2: a row read in its place, asked again later and not answered for, leaves complete() as it was", async () => {
    const t = await readThen({ LEAN_MAX_FETCH_FAILS: "3", LEAN_GIVE_UP_MS: "60000" });
    const real = t.c.rpc;
    const again = indexer(async (m, p) => { if (m === "getTransaction" && p[0] === "c") return null; if (m === "getBlock" && p[0] === 110) throw new Error("pruned"); return real(m, p); }, t.store, { LEAN_MAX_FETCH_FAILS: "3", LEAN_GIVE_UP_MS: "60000" });
    t.store.readAgain("c");
    for (let i = 0; i < 12; i++) await again.pass();
    expect(t.store.seenSlot("c")).toBe(0);
    expect(again.idx.complete()).toBe(true);
  });

  it("held 3: unseen again at the end of the first full pass of a new file, then its block is not on the chain", async () => {
    const c = chain(HISTORY(), { c: [fillIx, clearIx] }), t = indexer(c.rpc);
    await t.pass();
    expect(t.store.seen("c")).toBe(false);
    c.blocks.splice(2, 1); c.blocks.push({ slot: 112, sigs: [] }, { slot: 115, sigs: ["d"] });
    await t.pass(); await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "d"]);
  });

  it("held 4: rows of one transaction at two slots, the read mark at one of them", async () => {
    const t = await readThen();
    t.c.blocks[2] = { slot: 117, sigs: ["c"] };
    t.store.db.prepare("DELETE FROM seen WHERE signature='c'").run(); t.store.markSeen("c", 117);
    await t.store.deps().insertLeanEvents([{ signature: "c", ix_index: 0, inner_index: -1, kind: "market_winddown", slab_address: "other", actor: null, subject: null, amount: null, detail: {}, slot: 117, block_time: null } as never]);
    const again = indexer(t.c.rpc, t.store);
    await again.pass(); await again.pass();
    expect(times(t.store).find((r) => r.startsWith("c "))).toBe(`c ${AT(117)}`);
  });

  it("held 5: read ahead, then a restart, then it is listed again and not handed out: complete() stays false", async () => {
    const t = await readThen();
    t.c.blocks.push({ slot: 115, sigs: ["d"] }); await t.idx.pass([DEX], true);
    t.c.blocks.splice(3, 1); t.c.blocks.push({ slot: 117, sigs: [] }, { slot: 119, sigs: ["d"] }); t.c.view.lost = [117]; t.c.view.untold = ["d"];
    const again = indexer(t.c.rpc, t.store), said: boolean[] = [];
    for (let i = 0; i < 40; i++) { await again.pass(); said.push(again.idx.complete()); }
    expect(sigs(t.store)).toContain("d");
    expect(said.slice(11)).not.toContain(true);
  });

  const event = (signature: string, slot: number) => ({ signature, ix_index: 0, inner_index: -1, kind: "market_winddown", slab_address: "other", actor: null, subject: null, amount: null, detail: {}, slot, block_time: null }) as never;
  const slotsOf = (store: LocalLeanStore, sig: string) => (store.db.prepare("SELECT DISTINCT slot FROM lean_events WHERE signature=? ORDER BY slot").all(sig) as { slot: number }[]).map((r) => r.slot);

  it("held 6: rows at two slots and no read mark, the chain holds one: the other slot is asked, too", async () => {
    const t = await readThen();
    await t.store.deps().insertLeanEvents([event("c", 117)]);
    t.store.db.prepare("DELETE FROM seen WHERE signature='c'").run(); t.c.view.unlisted = ["c"]; t.c.blocks.push({ slot: 119, sigs: [] });
    const again = indexer(t.c.rpc, t.store);
    await again.pass();
    expect(slotsOf(t.store, "c")).not.toContain(117);
    t.c.view.unlisted = []; await again.pass(); await again.pass();
    expect([slotsOf(t.store, "c"), sigs(t.store)]).toEqual([[110], ["a", "b", "c"]]);
  });

  it("held 7: not listed, and the chain lacks the marked slot while it holds the transaction at another slot of its rows: nothing is removed", async () => {
    const t = await readThen();
    t.c.blocks[2] = { slot: 110, sigs: [] }; t.c.blocks.push({ slot: 117, sigs: ["c"] }, { slot: 119, sigs: [] });
    await t.store.deps().insertLeanEvents([event("c", 117)]);
    t.c.view.unlisted = ["c"];
    await t.pass(); await t.pass();
    expect(sigs(t.store)).toEqual(["a", "b", "c"]);
  });

  it("held 8: a vault row without an event counts as a row of its time", async () => {
    const t = await readThen();
    await t.store.deps().upsertLpVaultEvents("devnet" as never, [{ signature: "v", ixIndex: 0, slot: 115, blockTime: 1_800_000_000 - 1_000 + 115 } as never]);
    t.c.blocks.push({ slot: 117, sigs: [] }, { slot: 119, sigs: [] }); t.c.view.lost = [117];
    const again = indexer(t.c.rpc, t.store);
    for (let i = 0; i < 12; i++) await again.pass();
    expect(again.idx.complete()).toBe(false);
  });

  it("held 11: a row without a block time is in no figure of the last 24 h and does not hold them back", async () => {
    const t = await readThen();
    await t.store.deps().upsertLpVaultEvents("devnet" as never, [{ signature: "v", ixIndex: 0, slot: 115, blockTime: null } as never]);
    t.c.blocks.push({ slot: 117, sigs: [] }, { slot: 119, sigs: [] }); t.c.view.lost = [117];
    const again = indexer(t.c.rpc, t.store);
    for (let i = 0; i < 12; i++) await again.pass();
    expect(again.idx.complete()).toBe(true);
  });

  it("held 12: rows at two slots, neither answered, a pass had read the lower one: not complete", async () => {
    const t = await readThen();
    await t.store.deps().insertLeanEvents([event("c", 117)]);
    t.store.db.prepare("DELETE FROM seen WHERE signature='c'").run(); t.store.setMeta("was:c", "110");
    t.c.blocks.push({ slot: 117, sigs: [] }, { slot: 119, sigs: [] }); t.c.view.lost = [110, 117];
    const again = indexer(t.c.rpc, t.store);
    for (let i = 0; i < 12; i++) await again.pass();
    expect(again.idx.complete()).toBe(false);
  });

  it("held 13: one that a file of an earlier version owed without having read it is not taken as read", async () => {
    const t = await readThen();
    t.c.blocks.push({ slot: 115, sigs: ["d"] }); await t.idx.pass([DEX], true);
    t.store.markSeen("d", 0); t.store.setMeta("owed:d", "x");
    t.store.readAgain("d");
    expect(t.store.readAt("d")).toBeNull();
  });

  it("held 14: an owed one with rows at two slots is read back to the lower one", async () => {
    const t = await readThen();
    await t.store.deps().insertLeanEvents([event("c", 117)]);
    t.store.readAgain("c");
    expect(t.store.getMeta("unread")).toBe("110");
  });

  /** `c` read at 110 and `d` above it; then a second row of `c` at 117, whose block does not hold it, and `c` not listed */
  async function twoSlots() {
    const t = await readThen();
    t.c.blocks.push({ slot: 121, sigs: ["d"] }); await t.pass(); await t.pass();
    await t.store.deps().insertLeanEvents([event("c", 117)]);
    t.c.blocks.push({ slot: 117, sigs: [] }); t.c.view.unlisted = ["c"];
    return t;
  }
  const back = async (t: Awaited<ReturnType<typeof twoSlots>>) => {
    const again = indexer(t.c.rpc, t.store);
    await again.pass();
    expect(slotsOf(t.store, "c")).not.toContain(117);
    const from = t.store.getMeta("unread");
    t.c.view.unlisted = []; t.c.view.lost = []; await again.pass(); await again.pass();
    expect([from, slotsOf(t.store, "c"), sigs(t.store)]).toEqual(["110", [110], ["a", "b", "c", "d"]]);
  };

  it("held 9: no read mark, the chain lacks one slot and gives no answer for the other: read back to that other one", async () => {
    const t = await twoSlots();
    t.store.db.prepare("DELETE FROM seen WHERE signature='c'").run(); t.c.view.lost = [110];
    await back(t);
  });

  it("held 10: the read mark at one slot, the chain lacks the other: read back to the marked one", async () => {
    await back(await twoSlots());
  });
});
