/**
 * F15: a position closed by a wind-down (Core StartWindDown + ClearDeadLeg, no trade) is a row in the trader's history, and the wind-down is an event.
 * Fixture: tests/fixtures/lean/winddown-devnet = the three real devnet transactions of walk-5 (21 Dec 2026): InitPortfolio, the 20000 open, and the user's Close
 * (slot 535365336: [StartWindDown, ClearDeadLeg, RiskController SyncRec]; the SyncRec log says the record went 20000 -> 0).
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, expect, it, vi } from "vitest";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});

import { LocalLeanStore } from "../../src/lean/local-store.js";
import { recordLeanTransaction } from "../../src/services/leanRecorder.js";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { le64, marketBytes } from "./synth.js";

const DIR = path.join(__dirname, "../fixtures/lean/winddown-devnet");
const manifest = JSON.parse(fs.readFileSync(path.join(DIR, "manifest.json"), "utf8"));
const programs = programsFromJson(manifest.programs);
const txs: any[] = fs.readFileSync(path.join(DIR, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));
const parsed = (t: any) => leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime });
const noState = () => undefined;
const CLOSE_SIG = "237TzJkuFayX4mMnoC43gmLFSoozVrCjfXNoTC6dS21gpt3ABZZej1RTMezZZXuhNq8xxdbkK4YPFvTwSmLrQGgF";
const { market, wallet, portfolio } = manifest;

const P2 = "So11111111111111111111111111111111111111112";
const OTHER_WALLET = "SysvarC1ock11111111111111111111111111111111";
const OTHER_PFL = "SysvarRent111111111111111111111111111111111";
const complete = (store: LocalLeanStore) => store.setMeta("backfilled", "2026-12-21T00:00:00Z"); // the history was read from its start

/** a recorded fill of `pfl` (owner `wallet`) on the market, slot below the close: one trade row and its fill event (the shape the decoder writes) */
async function addFill(store: LocalLeanStore, o: { sig: string; slot: number; pfl: string; wallet: string; side: "long" | "short"; size: string; detail?: Record<string, unknown> }) {
  const d = store.deps();
  await d.insertTradeRows([{ slab_address: market, trader: o.wallet, side: o.side, size: o.size, price: 1, fee: 0, tx_signature: o.sig, asset_index: 0, leg_index: 0, is_liquidation: false, size_provenance: "legacy_unverified" } as any]);
  await d.insertLeanEvents([{ signature: o.sig, ix_index: 0, inner_index: 100000, kind: "fill", slab_address: market, actor: o.wallet, subject: o.pfl, amount: o.size, detail: { fill_ordinal: 0, ...(o.detail ?? {}) }, slot: o.slot, block_time: null }]);
}
async function addEvent(store: LocalLeanStore, e: { sig: string; kind: string; slot: number; subject?: string | null; actor?: string | null; slab?: string | null; detail?: Record<string, unknown> }) {
  await store.deps().insertLeanEvents([{ signature: e.sig, ix_index: 0, inner_index: -1, kind: e.kind as any, slab_address: e.slab ?? market, actor: e.actor ?? null, subject: e.subject ?? null, amount: null, detail: e.detail ?? {}, slot: e.slot, block_time: null }]);
}
/** the close transaction (txs[2]) for another portfolio / another signature / without the SyncRec instruction */
function closeTx(o: { sig?: string; pfl?: string; noSync?: boolean; noWindDown?: boolean }) {
  let j = JSON.stringify(txs[2]);
  if (o.pfl) j = j.split(portfolio).join(o.pfl);
  const t = JSON.parse(j);
  if (o.sig) t.signature = o.sig;
  const ixs = t.tx.transaction.message.instructions as any[];
  const keep = ixs.filter((i) => !(o.noSync && i.programId === manifest.programs.riskController) && !(o.noWindDown && i.programId === manifest.programs.core && i.data === "F"));
  t.tx.transaction.message.instructions = keep;
  if (o.noSync || o.noWindDown) { t.tx.meta.innerInstructions = []; if (o.noSync) t.tx.meta.logMessages = t.tx.meta.logMessages.filter((l: string) => !l.includes("0x9d")); if (o.noWindDown) t.tx.meta.logMessages = t.tx.meta.logMessages.filter((_: string, i: number) => i !== 7 && i !== 8); }
  return t;
}
const closeRows = (store: LocalLeanStore) => (store.db.prepare("SELECT tx_signature s, size, row FROM trades WHERE kind='wind_down_close' ORDER BY tx_signature").all() as any[]).map((r) => [r.s, r.size, JSON.parse(r.row).size_evidence]);

async function replay(store: LocalLeanStore, list = txs) {
  for (const t of list) await recordLeanTransaction(parsed(t), programs, noState, store.deps());
}

describe("F15 wind-down close in the history", () => {
  it("re-ingesting the captured transactions yields the open, then a wind_down_close row, and the wind-down event", async () => {
    const store = new LocalLeanStore(":memory:");
    complete(store);
    await replay(store);
    await replay(store); // idempotent
    const rows = store.trades({ trader: wallet, limit: 10 }) as any[];
    expect(rows.map((r) => [r.kind, r.side, r.size, r.price, r.is_liquidation])).toEqual([
      ["wind_down_close", "short", "20000", null, false], // newest first: the closing direction of a long
      ["trade", "long", "20000", 46546.928695, false],
    ]);
    expect(rows[0]).toMatchObject({ tx_signature: CLOSE_SIG, slab_address: market, closed_side: "long", size_evidence: "fills_net+evt_sync", fee: 0 });
    const wd = store.events({ market, kind: "market_winddown", limit: 10 }) as any[];
    expect(wd).toHaveLength(1);
    expect(wd[0]).toMatchObject({ signature: CLOSE_SIG, slot: 535365336, actor: wallet, block_time: "2026-12-21T03:20:50.000Z" });
    const dl = store.events({ market, kind: "dead_leg_cleared", limit: 10 }) as any[];
    expect(dl).toHaveLength(1);
    expect(dl[0]).toMatchObject({ actor: wallet, subject: portfolio, amount: "20000", detail: { side: "long", wind_down: true, size_evidence: "fills_net+evt_sync" } });
    expect((store.events({ actor: wallet, limit: 50 }) as any[]).some((e) => e.kind === "market_winddown")).toBe(true);
    expect(store.counts().trades).toBe(2);
  });

  it("without recorded history (no context) the close stays an event: no trade row is guessed", () => {
    const d = decodeLeanTransaction(parsed(txs[2]), programs, noState);
    expect(d.trades).toEqual([]);
    expect(d.events.map((e) => e.kind)).toEqual(expect.arrayContaining(["market_winddown", "dead_leg_cleared"]));
    expect(d.unresolved.some((u) => u.op === "ClearDeadLeg")).toBe(true);
  });

  it("a RiskController record that disagrees with the recorded fills writes no row", async () => {
    const store = new LocalLeanStore(":memory:");
    complete(store);
    await replay(store, txs.slice(0, 2));
    const t = JSON.parse(JSON.stringify(txs[2]));
    t.tx.meta.logMessages = t.tx.meta.logMessages.map((l: string) => l.replace("0x4e20", "0x4e21"));
    await recordLeanTransaction(parsed(t), programs, noState, store.deps());
    expect((store.trades({ trader: wallet, limit: 10 }) as any[]).map((r) => r.kind)).toEqual(["trade"]);
  });

  it("a re-read of the close does not double it, and the net after a clear counts only later fills (close rows are not part of the net)", async () => {
    const store = new LocalLeanStore(":memory:");
    complete(store);
    await replay(store);
    store.db.exec("DELETE FROM seen");
    await replay(store);
    expect(closeRows(store)).toEqual([[CLOSE_SIG, "20000", "fills_net+evt_sync"]]);
    const ctx = store.positionContext();
    expect(ctx.netPosition(portfolio, market, { slot: 535365335, signature: "x" })).toBe(20000n); // before the close: the open
    expect(ctx.netPosition(portfolio, market, { slot: 535365400, signature: "x" })).toBe(0n); // after the clear: the open is behind it, the close row adds nothing
  });

  it("F1: two portfolios of one wallet (20000 + 5000), close of the first without a SyncRec: one row of 20000, none for the other", async () => {
    const store = new LocalLeanStore(":memory:");
    complete(store);
    await replay(store, txs.slice(0, 2));
    await addEvent(store, { sig: "openP2", kind: "portfolio_open", slot: 535363000, subject: P2, actor: wallet });
    await addFill(store, { sig: "fillP2", slot: 535363800, pfl: P2, wallet, side: "long", size: "5000" });
    await recordLeanTransaction(parsed(closeTx({ noSync: true })), programs, noState, store.deps());
    expect(closeRows(store)).toEqual([[CLOSE_SIG, "20000", "fills_net"]]);
    // and the close of the other portfolio is its own 5000
    await recordLeanTransaction(parsed(closeTx({ pfl: P2, sig: "closeP2", noSync: true })), programs, noState, store.deps());
    expect(closeRows(store)).toEqual([[CLOSE_SIG, "20000", "fills_net"], ["closeP2", "5000", "fills_net"]]);
  });

  it("without a SyncRec the portfolio's own fills decide; with one that disagrees with them there is no row", async () => {
    const store = new LocalLeanStore(":memory:");
    complete(store);
    await replay(store, txs.slice(0, 2));
    await addEvent(store, { sig: "openP2", kind: "portfolio_open", slot: 535363000, subject: P2, actor: wallet });
    await addFill(store, { sig: "fillP2", slot: 535363800, pfl: P2, wallet, side: "long", size: "5000" });
    await recordLeanTransaction(parsed(closeTx({ pfl: P2, sig: "closeP2" })), programs, noState, store.deps()); // SyncRec says 20000, P2's fills say 5000
    expect(closeRows(store)).toEqual([]);
  });

  it("no row when the size is not certain: history not complete, unresolved fill of the portfolio, short/LP side of a fill, liquidation, same-slot fill", async () => {
    const run = async (setup: (s: LocalLeanStore) => Promise<void>, full = true) => {
      const store = new LocalLeanStore(":memory:");
      if (full) complete(store);
      await replay(store, txs.slice(0, 2));
      await setup(store);
      await recordLeanTransaction(parsed(closeTx({ noSync: true })), programs, noState, store.deps());
      return closeRows(store);
    };
    expect(await run(async () => {}, false)).toEqual([]); // indexer did not read the history from its start
    expect(await run(async (s) => { s.setMeta("skipped:abc", "gave up"); })).toEqual([]);
    expect(await run(async (s) => addEvent(s, { sig: "u1", kind: "unresolved_fill", slot: 535363900, slab: null, detail: { op: "TradeWithMatcher", portfolios: [portfolio, "x"] } }))).toEqual([]);
    expect(await run(async (s) => addEvent(s, { sig: "u1", kind: "unresolved_fill", slot: 535363900, slab: null, detail: { op: "Trade" } }))).toEqual([]); // marker written before it named its portfolios
    expect(await run(async (s) => addEvent(s, { sig: "u2", kind: "unresolved_fill", slot: 535363900, slab: null, detail: { op: "Trade", portfolios: [OTHER_PFL] } }))).toEqual([[CLOSE_SIG, "20000", "fills_net"]]); // someone else's: no effect
    expect(await run(async (s) => addFill(s, { sig: "short1", slot: 535363900, pfl: OTHER_PFL, wallet: OTHER_WALLET, side: "long", size: "7", detail: { short_portfolio: portfolio } }))).toEqual([]); // the portfolio was the short side
    expect(await run(async (s) => addFill(s, { sig: "lp1", slot: 535363900, pfl: OTHER_PFL, wallet: OTHER_WALLET, side: "short", size: "7", detail: { lp_portfolio: portfolio, via: "RiskController", short_portfolio: OTHER_PFL } }))).toEqual([]); // the LP side
    expect(await run(async (s) => addEvent(s, { sig: "liq1", kind: "liquidation", slot: 535363900, subject: portfolio, actor: wallet }))).toEqual([]);
    expect(await run(async (s) => addFill(s, { sig: "same", slot: 535365336, pfl: portfolio, wallet, side: "long", size: "1" }))).toEqual([]); // order inside the slot unknown
  });

  it("the market's own state is no evidence: the real devnet reading (status 1, windDownSlot 0) of a clear with no StartWindDown known gives no row (the ingest-level case is in windDownReview2.test.ts)", async () => {
    const store = new LocalLeanStore(":memory:");
    complete(store);
    await replay(store, txs.slice(0, 2));
    const real = new Uint8Array(Buffer.from(fs.readFileSync(path.join(DIR, "market-7BYQ.b64"), "utf8"), "base64"));
    expect(real[4]).toBe(1); // STATUS_WINDDOWN
    expect(Buffer.from(real).readBigUInt64LE(96)).toBe(0n); // the deployed Core never writes windDownSlot
    const t = closeTx({ noWindDown: true });
    const d0 = decodeLeanTransaction(parsed(t), programs, (k) => (k === market ? { post: real } : undefined), store.positionContext());
    expect(d0.events.find((e) => e.kind === "dead_leg_cleared")!.detail).toMatchObject({ wind_down: false });
    expect(d0.trades).toEqual([]);
    await recordLeanTransaction(parsed(t), programs, (k) => (k === market ? { post: real } : undefined), store.deps());
    expect(closeRows(store)).toEqual([]);
  });

  it("the re-read is the service's, not the opener's: another tool opening the DB first changes nothing; the flag is set only after a clean full pass", () => {
    const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "f15-")), "x.sqlite");
    const tool = new LocalLeanStore(file); // any process opening the file first (a tool, a test)
    tool.db.exec(`INSERT INTO trades (tx_signature,leg_index,slab_address,trader,side,size,price,fee,is_liquidation,created_at,row) VALUES ('s1',0,'m','w','long','5',1.5,0,0,'2026-12-21T03:00:00Z','{"trader":"w","side":"long","size":"5","price":1.5}');
      INSERT INTO lean_events VALUES ('${CLOSE_SIG}',4,-1,'dead_leg_cleared','m',NULL,'p',NULL,9,NULL,'{}');
      INSERT INTO lean_events VALUES ('um',0,-1,'unresolved_fill',NULL,NULL,NULL,NULL,8,NULL,'{}');
      INSERT INTO seen VALUES ('${CLOSE_SIG}',9); INSERT INTO seen VALUES ('um',8); INSERT INTO seen VALUES ('other',7); INSERT INTO meta VALUES ('backfilled','x');`);
    expect(tool.trades({ trader: "w", limit: 5 })).toEqual([{ trader: "w", side: "long", size: "5", price: 1.5, kind: "trade" }]);
    expect(tool.seen(CLOSE_SIG)).toBe(true); // nothing consumed
    expect(tool.getMeta("catchup")).toBeNull();
    tool.db.close();
    const svc = new LocalLeanStore(file);
    expect(svc.startReread()).toBe(true);
    expect(svc.seen(CLOSE_SIG)).toBe(false);
    expect(svc.seen("um")).toBe(false);
    expect(svc.seen("other")).toBe(true);
    expect(svc.getMeta("catchup")).not.toBeNull();
    svc.db.close();
    const svc2 = new LocalLeanStore(file); // the service was stopped before its pass finished: the re-read repeats
    expect(svc2.startReread()).toBe(true);
    svc2.finishReread();
    expect(svc2.startReread()).toBe(false);
    expect(svc2.seen("other")).toBe(true);
  });
});

describe("a clear read while a listing's gap mark stands", () => {
  it("has no row then, and gets it once the listings show what they lacked", async () => {
    let chain = txs.slice(0, 2), hidden = "";
    const rpc: RpcCall = async (method, params: any) => {
      if (method === "getSignaturesForAddress") {
        let l = chain.filter((t) => t.signature !== hidden && t.tx.transaction.message.accountKeys.some((k: any) => (k.pubkey ?? k) === params[0])).reverse();
        if (params[1].before) l = l.slice(l.findIndex((t) => t.signature === params[1].before) + 1);
        return l.slice(0, params[1].limit).map((t) => ({ signature: t.signature, slot: t.slot, err: null }));
      }
      if (method === "getTransaction") { const t = chain.find((x) => x.signature === params[0]); return t ? { ...t.tx, slot: t.slot, blockTime: t.blockTime } : null; }
      if (method === "getMultipleAccounts") return { context: { slot: 535_365_400 }, value: params[0].map(() => null) };
      throw new Error(method); // no proof about a block either way
    };
    const store = new LocalLeanStore(":memory:");
    let now = 1_800_000_000_000;
    const idx = new Indexer({ store, rpc, programs, sources: [manifest.dex], pollMs: 30_000, now: () => now });
    const pass = async () => { now += 60_000; return idx.pass(); };
    await pass(); await pass();
    chain = txs; hidden = txs[1].signature; // the clear comes, and the node leaves the open out of its listing
    for (let i = 0; i < 3; i++) await pass();
    expect([store.seen(CLOSE_SIG), store.skipped(), closeRows(store)]).toEqual([true, 1, []]);
    hidden = "";
    await pass(); // listed again: the mark goes
    expect([store.skipped(), idx.behind]).toEqual([0, true]);
    await pass();
    expect([idx.behind, closeRows(store)]).toEqual([false, [[CLOSE_SIG, "20000", "fills_net+evt_sync"]]]);
  });
});
