/** A dead-leg clear is worked out from what is on record before it. What it used is removed with its block: it is worked out again, as a new file has it. What it did not use leaves it as it is. */
import { describe, expect, it, vi } from "vitest";
vi.mock("@percolatorct/shared", async (orig) => ({ ...(await orig<any>()), getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() }));
import { PublicKey } from "@solana/web3.js";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MAGIC, RwMktOff } from "../../src/lean/layout.js";
process.env.NETWORK ??= "devnet";
const pk = (n: number) => { const b = new Uint8Array(32); b[0] = n; b[31] = 1; return new PublicKey(b).toBase58(); };
const CORE = pk(1), DEX = pk(2), M1 = pk(3), M2 = pk(4), P1 = pk(5), P2 = pk(6), LP = pk(9), O1 = pk(7), O2 = pk(8), OLP = pk(10), O3 = pk(11), VAULT = pk(12), REG = pk(13), REC = pk(14);
process.env.PROGRAM_ID ??= CORE;
const programs = programsFromJson({ core: CORE, vault: VAULT, dex: DEX, coreRules: "rewrite-v1" });
const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const b58 = (d: Uint8Array) => { let n = 0n, z = 0, out = ""; while (z < d.length && d[z] === 0) z++; for (const x of d) n = n * 256n + BigInt(x); for (; n > 0n; n /= 58n) out = B58[Number(n % 58n)] + out; return "1".repeat(z) + out; };
const ix = (accounts: string[], data: Uint8Array, programId = CORE) => ({ programId, accounts, data: b58(data), stackHeight: 1 });
const u = (...b: number[]) => new Uint8Array(b);
const owner: Record<string, string> = { [P1]: O1, [P2]: O2, [LP]: OLP };
const I = {
  market: (m: string) => { const d = new Uint8Array(209); d[0] = 2; return ix([DEX, m, pk(20), pk(21)], d); },
  open: (p: string, o = owner[p]) => ix([DEX, p, o], u(5)),
  trade: (buyer: string, seller: string, m: string, q: number) => { const d = new Uint8Array(19), v = new DataView(d.buffer); d[0] = 11; v.setBigUint64(3, BigInt(q), true); v.setBigUint64(11, 100_000_000n, true); return ix([DEX, buyer, seller, owner[buyer], owner[seller], m], d); },
  wind: (m: string) => ix([m], u(14)),
  clear: (m: string, p: string) => ix([m, p], u(13)),
  liq: (p: string, m: string) => ix([DEX, p, m], u(12)),
  liq2: (p: string) => ix([DEX, p, M1, M2], u(12)),
  redeem: () => { const d = new Uint8Array(9); d[0] = 5; d[1] = 7; return ix([REG, REC, O1], d, VAULT); },
  vault: () => ix([REG, O1, DEX, LP], u(0), VAULT),
};
type Tx = { sig: string; ixs: ReturnType<typeof ix>[]; aside?: boolean };
type Block = { slot: number; txs: Tx[] };
const T0 = 1_800_000_000;
const blockTime = (slot: number) => T0 - 1000 + slot;
function node(blocks: Block[]) {
  const n = { blocks, lost: new Set<number>(), failTx: new Set<string>(), failOnce: 0, accountsFail: false, calls: 0 };
  const sorted = () => [...n.blocks].sort((a, b) => a.slot - b.slot);
  const rpc: RpcCall = async (method, params) => {
    n.calls++;
    const held = sorted();
    if (method === "getSignaturesForAddress") {
      const a = params[0] as string, c = params[1] as any;
      let l = held.flatMap((b) => b.txs.filter((t) => (a === DEX ? !t.aside : t.ixs.some((i) => i.accounts.includes(a)))).map((t) => ({ signature: t.sig, slot: b.slot, err: null }))).reverse();
      if (c?.before) { const at = l.findIndex((x) => x.signature === c.before); l = at < 0 ? [] : l.slice(at + 1); }
      return l.slice(0, c?.limit ?? 1000);
    }
    if (method === "getTransaction") {
      const sig = params[0] as string;
      if (n.failTx.has(sig)) return null;
      if (n.failOnce > 0) { n.failOnce--; throw new Error("busy"); }
      const b = held.find((x) => x.txs.some((t) => t.sig === sig)); if (!b) return null;
      const t = b.txs.find((x) => x.sig === sig)!, keys = [...new Set(["fee" , ...t.ixs.flatMap((i) => [...i.accounts, i.programId])])].map((k) => (k === "fee" ? pk(30) : k));
      return { slot: b.slot, blockTime: blockTime(b.slot), transaction: { signatures: [sig], message: { accountKeys: keys.map((pubkey) => ({ pubkey })), instructions: t.ixs } }, meta: { err: null, innerInstructions: [], logMessages: null, preTokenBalances: [], postTokenBalances: [] } };
    }
    if (method === "getBlocks") { const [f, t] = params as [number, number]; return held.map((b) => b.slot).filter((s) => s >= f && s <= t && !n.lost.has(s)); }
    if (method === "getBlock") { const at = held.findIndex((b) => b.slot === params[0]); if (at < 0 || n.lost.has(params[0] as number)) throw new Error("skipped"); return { parentSlot: at > 0 ? held[at - 1].slot : 0, signatures: held[at].txs.map((t) => t.sig) }; }
    if (method === "getMultipleAccounts") {
      if (n.accountsFail) throw new Error("accounts busy");
      return { context: { slot: 1e9 }, value: (params[0] as string[]).map((k) => { if (k !== M1 && k !== M2) return null; const b = Buffer.alloc(424); b.writeUInt32LE(MAGIC.MARKET, 0); b.set(new PublicKey(DEX).toBytes(), RwMktOff.dex); b[RwMktOff.status] = held.some((x) => x.txs.some((t) => t.ixs.some((i) => i.accounts.length === 1 && i.accounts[0] === k))) ? 1 : 0; b.writeBigUInt64LE(60_000_000n, RwMktOff.markPrice); return { owner: CORE, data: [b.toString("base64"), "base64"] }; }) };
    }
    if (method === "getRecentPerformanceSamples") return [];
    throw new Error(method);
  };
  return { n, rpc };
}
function svc(rpc: RpcCall, store = new LocalLeanStore(":memory:"), env: Record<string, string> = {}, clock = { now: T0 * 1000 }) {
  const logs: string[] = [];
  const idx = new Indexer({ store, rpc, programs, sources: [DEX], pollMs: 30_000, env, now: () => clock.now, log: (l) => logs.push(l) });
  return { idx, store, clock, logs, pass: async (n = 1) => { for (let i = 0; i < n; i++) { clock.now += 60_000; await idx.pass(); } } };
}
const trades = (s: LocalLeanStore) => (s.db.prepare("SELECT tx_signature s, leg_index l, slab_address m, trader t, side, size, created_at c, kind k FROM trades ORDER BY 1,2,3").all() as any[]).map((r) => Object.values(r).join("|"));
const events = (s: LocalLeanStore) => (s.db.prepare("SELECT signature, ix_index, inner_index, kind, slab_address, actor, subject, amount, slot, block_time FROM lean_events ORDER BY 1,2,3,4").all() as any[]).map((r) => Object.values(r).join("|"));
async function fresh(blocks: Block[]) { const { rpc } = node(structuredClone(blocks)), t = svc(rpc); for (let i = 0; i < 6; i++) await t.pass(); return { trades: trades(t.store), events: events(t.store), complete: t.idx.complete() }; }

const tx = (sig: string, ...ixs: any[]): Tx => ({ sig, ixs });
const aside = (sig: string, ...ixs: any[]): Tx => ({ sig, ixs, aside: true });
const base = (): Block[] => [{ slot: 10, txs: [tx("mk", I.market(M1), I.market(M2), I.open(P1), I.open(P2), I.open(LP))] }, { slot: 12, txs: [tx("f0", I.trade(P1, LP, M1, 100), I.trade(P2, LP, M1, 40))] }];
/** read `blocks`, take the block `gone` away (replace by an empty one), pass; compare with a fresh file */
async function purge(name: string, blocks: Block[], change: (b: Block[]) => Block[], n = 4) {
  const { n: nd, rpc } = node(blocks), t = svc(rpc); await t.pass(4);
  const before = trades(t.store); expect([name, before, events(t.store)]).toEqual([name, (await fresh(blocks)).trades, (await fresh(blocks)).events]);
  nd.blocks = change(structuredClone(blocks)); const said: unknown[] = [];
  const f = await fresh(nd.blocks);
  for (let i = 0; i < n; i++) { await t.pass(); said.push([t.idx.complete(), JSON.stringify(trades(t.store)) === JSON.stringify(f.trades), JSON.stringify(events(t.store)) === JSON.stringify(f.events)].join()); }
  return { before, after: trades(t.store), ev: events(t.store), f, said };
}
const drop = (slot: number) => (b: Block[]) => b.map((x) => (x.slot === slot ? { slot, txs: [] } : x));
const W = { slot: 20, txs: [tx("w", I.wind(M1))] }, TAIL = { slot: 60, txs: [tx("z", I.trade(P2, LP, M2, 1))] };
const C = (slot: number, sig = "c", p = P1, m = M1) => ({ slot, txs: [tx(sig, I.clear(m, p))] });
describe("each input removed", () => {
  it.each<[string, Block[], number]>([
    ["fill", [{ slot: 15, txs: [tx("f", I.trade(P1, LP, M1, 5))] }, W, C(30), TAIL], 15],
    ["only later clear of two", [W, C(30), C(40, "c2"), TAIL], 30],
    ["two clears with fill between", [W, C(30), { slot: 33, txs: [tx("f", I.trade(P1, LP, M1, 7))] }, C(40, "c2"), TAIL], 30],
    ["fill between", [W, C(30), { slot: 33, txs: [tx("f", I.trade(P1, LP, M1, 7))] }, C(40, "c2"), TAIL], 33],
    ["wind-down", [W, C(30), C(31, "c2", P2), TAIL], 20],
    ["second wind-down stays", [W, { slot: 25, txs: [tx("w2", I.wind(M1))] }, C(30), TAIL], 20],
    ["core op 12 makes it known again", [{ slot: 15, txs: [tx("l", I.liq(P2, M1))] }, W, C(30), C(31, "c2", P2), TAIL], 15],
    ["op 12 over two markets (no market)", [{ slot: 15, txs: [tx("l", I.liq2(P2))] }, W, C(30), TAIL], 15],
    ["short side fill", [{ slot: 15, txs: [tx("s", I.trade(P2, P1, M1, 3))] }, W, C(30), TAIL], 15],
    ["second owner", [{ slot: 15, txs: [tx("o", I.open(P1, O3))] }, W, C(30), TAIL], 15],
    ["same slot fill", [W, { slot: 30, txs: [tx("s", I.trade(P1, LP, M1, 3))] }, C(31, "c0", P2), TAIL], 30],
    ["clear + fill in one tx", [W, { slot: 30, txs: [tx("cf", I.clear(M1, P1), I.trade(P1, LP, M1, 9))] }, C(40, "c2"), TAIL], 30],
    ["chain of four", [W, C(30), C(32, "c2"), C(34, "c3"), { slot: 35, txs: [tx("f", I.trade(P1, LP, M1, 7))] }, C(36, "c4"), TAIL], 32],
  ])("%s", async (name, more, slot) => {
    const r = await purge(name, [...base(), ...more], drop(slot));
    expect([r.after, r.ev]).toEqual([r.f.trades, r.f.events]);
    expect(r.said.at(-1)).toBe("true,true,true"); for (const s of r.said) expect(s).not.toMatch(/^true,(false|true,false)/);
  });
});

describe("a dead-leg clear and what it did not use", () => {
  const F = { slot: 15, txs: [tx("f", I.trade(P2, LP, M1, 5))] };
  const closes = (store: LocalLeanStore) => trades(store).filter((x) => x.includes("wind_down"));
  /** read `blocks`, then `late`, then `F` (a purchase of another wallet) leaves the chain */
  async function unrelated(blocks: Block[], late?: (b: Block[]) => void, mark?: (s: LocalLeanStore) => void) {
    const { n, rpc } = node([...base(), F, ...blocks]), t = svc(rpc); await t.pass(4);
    if (late) { late(n.blocks); await t.pass(2); }
    mark?.(t.store);
    const before = closes(t.store);
    expect(before).toHaveLength(1);
    n.blocks = n.blocks.map((x) => (x.slot === 15 ? { slot: 15, txs: [] } : x)); await t.pass(5);
    expect(trades(t.store).some((x) => x.startsWith("f|"))).toBe(false);
    expect(closes(t.store)).toEqual(before);
  }
  it("inputs 1: a Core Op 12 of another portfolio, read later, in the clear's slot", () => unrelated([W, C(30), TAIL], (b) => b.find((x) => x.slot === 30)!.txs.push(tx("l", I.liq(P2, M1)))));
  it("inputs 2: a file with a gap mark", () => unrelated([W, C(30), TAIL], undefined, (s) => s.setMeta("skipped:x", "gone")));
  it("inputs 3: two clears of one portfolio in one slot", () => unrelated([W, { slot: 30, txs: [tx("c", I.clear(M1, P1)), tx("c2", I.clear(M1, P1))] }, TAIL]));

  it.each([["leaves the chain", undefined], ["lands again after the clear", 50]] as const)("a StartWindDown that no source lists, and it %s: held against the chain", async (_n, to) => {
    const blocks = [...base(), { slot: 20, txs: [aside("w", I.wind(M1))] }, C(30), TAIL];
    const { n, rpc } = node(blocks), t = svc(rpc);
    n.lost.add(20); await t.pass(4); // its block is not finalized yet: no answer for it
    n.blocks = [...blocks.map((x) => (x.slot === 20 ? { slot: 20, txs: [] } : x)), ...(to ? [{ slot: to, txs: [aside("w", I.wind(M1))] }] : [])]; n.lost.delete(20);
    const f = await fresh(n.blocks); await t.pass(8);
    expect([trades(t.store), events(t.store)]).toEqual([f.trades, f.events]);
  });

  it("a pass that fails after it removed an input: complete() is false until the clear is worked out", async () => {
    const blocks = [...base(), { slot: 15, txs: [tx("f", I.trade(P1, LP, M1, 5))] }, W, C(30), TAIL];
    const { n, rpc } = node(blocks), t = svc(rpc); await t.pass(4);
    expect(t.idx.complete()).toBe(true);
    n.blocks = [...blocks.map((x) => (x.slot === 15 ? { slot: 15, txs: [] } : x)), { slot: 70, txs: [tx("y", I.trade(P2, LP, M2, 1))] }];
    n.accountsFail = true; await t.pass();
    expect(trades(t.store).some((x) => x.startsWith("f|"))).toBe(false);
    expect(t.idx.complete()).toBe(false);
    n.accountsFail = false; await t.pass(3);
    expect([trades(t.store), t.idx.complete()]).toEqual([(await fresh(n.blocks)).trades, true]);
  });
});

describe("a dead-leg clear that cannot be fetched again", () => {
  it("keeps its row, is asked for again, and changes when it can be fetched", async () => {
    const blocks = [...base(), { slot: 15, txs: [tx("f", I.trade(P1, LP, M1, 5))] }, W, C(30), TAIL];
    const { n, rpc } = node(blocks), t = svc(rpc); await t.pass(4);
    const before = trades(t.store).filter((x) => x.includes("wind_down"));
    n.blocks = blocks.map((x) => (x.slot === 15 ? { slot: 15, txs: [] } : x)); n.failTx.add("c"); await t.pass(20);
    expect(trades(t.store).some((x) => x.startsWith("f|"))).toBe(false);
    expect(trades(t.store).filter((x) => x.includes("wind_down"))).toEqual(before);
    expect(t.store.owed()).toContain("c");
    n.failTx.delete("c"); await t.pass(40);
    expect(trades(t.store)).toEqual((await fresh(n.blocks)).trades);
  });
});

/** The list of what a clear reads, against the questions it asks: a row that changes an answer wakes the clear when it is removed. */
describe("what wakes a clear", () => {
  const row = (signature: string, kind: string, slot: number, f: { slab_address?: string; subject?: string; actor?: string; detail?: Record<string, unknown> }) =>
    ({ signature, ix_index: 0, inner_index: -1, kind, slab_address: null, actor: null, subject: null, amount: null, detail: {}, slot, block_time: null, ...f }) as never;
  it.each<[string, string, Parameters<typeof row>[3], boolean, boolean]>([
    // name, kind, fields, changes an answer, wakes
    ["a wind-down of the market", "market_winddown", { slab_address: M1 }, true, true],
    ["a wind-down of another market", "market_winddown", { slab_address: M2 }, false, false],
    ["a second owner", "portfolio_open", { subject: P1, actor: O3 }, true, true],
    ["an opening of another portfolio", "portfolio_open", { subject: P2, actor: O3 }, false, false],
    ["a liquidation of another portfolio", "liquidation", { slab_address: M1, subject: P2 }, true, true],
    ["a liquidation on another market", "liquidation", { slab_address: M2, subject: P2 }, false, false],
    ["a liquidation by trade of another portfolio", "liquidation", { slab_address: M1, subject: P2, detail: { by_trade: true } }, false, false],
    ["a fill", "fill", { slab_address: M1, subject: P1 }, true, true],
    ["a fill with it on the short side", "fill", { slab_address: M1, subject: P2, detail: { short_portfolio: P1 } }, true, true],
    ["a fill with it as the LP", "fill", { slab_address: M1, subject: P2, detail: { lp_portfolio: P1 } }, true, true],
    ["a fill with it as the other side", "fill", { slab_address: M1, subject: P2, detail: { other_portfolio: P1 } }, true, true],
    ["a fill between others", "fill", { slab_address: M1, subject: P2, detail: { lp_portfolio: LP } }, false, false],
    ["unknown, names it", "unresolved_fill", { slab_address: M1, detail: { op: "Trade", portfolios: [P1, LP] } }, true, true],
    ["unknown, names nobody", "unresolved_fill", { slab_address: M1, detail: { op: "Trade" } }, true, true],
    ["unknown liquidation of another", "unresolved_fill", { slab_address: M1, detail: { op: "Liquidate", portfolios: [P2] } }, true, true],
    ["unknown liquidation, no market", "unresolved_fill", { detail: { op: "Liquidate", portfolios: [P2] } }, true, true],
    ["unknown, no market, names others", "unresolved_fill", { detail: { op: "Trade", portfolios: [P2, LP] } }, false, false],
    ["unknown, no market, names it", "unresolved_fill", { detail: { op: "Trade", portfolios: [P1] } }, true, true],
    ["an RC split of it", "rc_split", { slab_address: M1, subject: P1, detail: { lp_portfolio: LP } }, true, true],
    ["an RC drain with it as the LP", "rc_drain", { slab_address: M1, subject: P2, detail: { lp_portfolio: P1 } }, true, true],
    ["an RC split of another", "rc_split", { slab_address: M1, subject: P2, detail: { lp_portfolio: LP } }, false, false],
  ])("%s", async (_n, kind, fields, changes, wakes) => {
    const s = new LocalLeanStore(":memory:");
    s.setMeta("backfilled", "x");
    await s.deps().insertLeanEvents([row("o", "portfolio_open", 10, { subject: P1, actor: O1 }), row("c", "dead_leg_cleared", 30, { slab_address: M1, subject: P1 }), row("x", kind, 20, fields)]);
    s.markSeen("c", 30);
    const ask = () => { const p = s.positionContext(); return [String(p.netPosition(P1, M1, { slot: 30, signature: "c" })), p.ownerOfPortfolio(P1, 30), p.windDownSlot(M1)].join(); };
    const answered = ask();
    s.dropTransaction("x");
    expect([ask() !== answered, s.seenSlot("c") === null]).toEqual([changes, wakes]);
  });
});
