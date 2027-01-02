/**
 * F15 review 2 (PR #578 at 6c84098): N1 ADL of another portfolio, N2 windDownSlot is 0 on the deployed Core, N3 fresh DB, N4 RC Split.
 * Principle: when the size or the wind-down fact is not certain, NO row (a missing row is acceptable, a wrong one is not).
 */
import fs from "node:fs";
import path from "node:path";
import { describe, expect, it, vi } from "vitest";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});

import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { recordLeanTransaction } from "../../src/services/leanRecorder.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";
import { ingestLean, programsFromJson, type RpcCall } from "../../src/lean/ingest.js";

const DIR = path.join(__dirname, "../fixtures/lean/winddown-devnet");
const manifest = JSON.parse(fs.readFileSync(path.join(DIR, "manifest.json"), "utf8"));
const programs = programsFromJson(manifest.programs);
const txs: any[] = fs.readFileSync(path.join(DIR, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));
const parsed = (t: any) => leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime });
const noState = () => undefined;
const CLOSE_SIG = "237TzJkuFayX4mMnoC43gmLFSoozVrCjfXNoTC6dS21gpt3ABZZej1RTMezZZXuhNq8xxdbkK4YPFvTwSmLrQGgF";
const { market, wallet, portfolio, dex } = manifest;
const OTHER_WALLET = "SysvarC1ock11111111111111111111111111111111";
const OTHER_PFL = "SysvarRent111111111111111111111111111111111";
const realMkt = new Uint8Array(Buffer.from(fs.readFileSync(path.join(DIR, "market-7BYQ.b64"), "utf8"), "base64")); // the real account read from devnet: status 1, windDownSlot 0
const complete = (store: LocalLeanStore) => store.setMeta("backfilled", "2026-12-21T00:00:00Z");

async function addEvent(store: LocalLeanStore, e: { sig: string; kind: string; slot: number; subject?: string | null; actor?: string | null; slab?: string | null; detail?: Record<string, unknown> }) {
  await store.deps().insertLeanEvents([{ signature: e.sig, ix_index: 0, inner_index: -1, kind: e.kind as any, slab_address: e.slab ?? market, actor: e.actor ?? null, subject: e.subject ?? null, amount: null, detail: e.detail ?? {}, slot: e.slot, block_time: null }]);
}
/** the close transaction (txs[2]) split: without its SyncRec, without its StartWindDown, or only its StartWindDown (a separate transaction) */
function variant(o: { noSync?: boolean; noWindDown?: boolean; onlyWindDown?: boolean; sig?: string; slot?: number }) {
  const t = JSON.parse(JSON.stringify(txs[2]));
  if (o.sig) t.signature = o.sig;
  if (o.slot) t.slot = o.slot;
  const core = manifest.programs.core;
  const keep = (t.tx.transaction.message.instructions as any[]).filter((i) => {
    if (o.noSync && i.programId === manifest.programs.riskController) return false;
    if (o.noWindDown && i.programId === core && i.data === "F") return false;
    if (o.onlyWindDown && !(i.programId === core && i.data === "F") && i.programId !== "ComputeBudget111111111111111111111111111111") return false;
    return true;
  });
  t.tx.transaction.message.instructions = keep;
  t.tx.meta.innerInstructions = [];
  // logs: [0-5] compute budget, [6,7] StartWindDown, [8,9] ClearDeadLeg, [10-12] RiskController SyncRec
  const lg: string[] = t.tx.meta.logMessages;
  if (o.onlyWindDown) t.tx.meta.logMessages = lg.slice(0, 8);
  else if (o.noWindDown) t.tx.meta.logMessages = [...lg.slice(0, 6), ...lg.slice(8)];
  else if (o.noSync) t.tx.meta.logMessages = lg.slice(0, 10);
  return t;
}
const closeRows = (store: LocalLeanStore) => (store.db.prepare("SELECT tx_signature s, size, row FROM trades WHERE kind='wind_down_close' ORDER BY tx_signature").all() as any[]).map((r) => [r.s, r.size, JSON.parse(r.row).size_evidence]);
async function replay(store: LocalLeanStore, list = txs) { for (const t of list) await recordLeanTransaction(parsed(t), programs, noState, store.deps()); }

/** a fake RPC over the fixture: dex lists the open and the clear; the market lists the standalone StartWindDown */
function fakeRpc(all: any[], listed: Record<string, string[]>) {
  const calls: string[] = [];
  const rpc: RpcCall = async (method, params) => {
    calls.push(method);
    if (method === "getSignaturesForAddress") {
      const sigs = (listed[params[0] as string] ?? []).map((s) => all.find((t) => t.signature === s)!).sort((a, b) => b.slot - a.slot);
      const before = (params[1] as { before?: string }).before;
      const idx = before ? sigs.findIndex((x) => x.signature === before) : -1;
      return (idx >= 0 ? sigs.slice(idx + 1) : sigs).map((t) => ({ signature: t.signature, slot: t.slot, err: null }));
    }
    if (method === "getTransaction") { const t = all.find((x) => x.signature === params[0])!; return { ...t.tx, slot: t.slot, blockTime: t.blockTime }; }
    if (method === "getMultipleAccounts") return { value: (params[0] as string[]).map(() => ({ data: [Buffer.from(realMkt).toString("base64"), "base64"] })) };
    throw new Error("unexpected " + method);
  };
  return { rpc, calls };
}

describe("F15 review 2", () => {
  it("N1 ADL: another portfolio's liquidation on the same market (unresolved marker or decoded) blocks the close row, even with a SyncRec that agrees", async () => {
    for (const noSync of [true, false]) {
      for (const kind of ["marker", "decoded"]) {
        const store = new LocalLeanStore(":memory:");
        complete(store);
        await replay(store, txs.slice(0, 2));
        if (kind === "marker") await addEvent(store, { sig: "liqV", kind: "unresolved_fill", slot: 535364000, detail: { op: "Liquidate", reason: "victim portfolio before/after or market state not available", portfolios: [OTHER_PFL] } });
        else await addEvent(store, { sig: "liqV2", kind: "liquidation", slot: 535364001, subject: OTHER_PFL, actor: OTHER_WALLET });
        const t = noSync ? variant({ noSync: true }) : txs[2];
        const r = await recordLeanTransaction(parsed(t), programs, noState, store.deps());
        expect(closeRows(store), `${kind} noSync=${noSync}`).toEqual([]);
        expect(r.decoded.unresolved.some((u) => u.op === "ClearDeadLeg")).toBe(true);
      }
    }
  });

  it("N2 deployed Core: the real market reading (status 1, windDownSlot 0) is no wind-down evidence; the ingest finds a StartWindDown sent ALONE earlier and then writes the row", async () => {
    const swd = variant({ onlyWindDown: true, sig: "SWDalone1111111111111111111111111111111111111111111111111111111111111111111111111111", slot: 535365000 });
    const clear = variant({ noWindDown: true });
    const all = [txs[0], txs[1], swd, clear];
    const store = new LocalLeanStore(":memory:");
    complete(store);
    const { rpc } = fakeRpc(all, { [dex]: [txs[0].signature, txs[1].signature, CLOSE_SIG], [market]: [swd.signature, txs[1].signature, CLOSE_SIG] });
    await ingestLean({ rpc, programs, sourceAddresses: [dex], limit: 100, pageToEnd: true, deps: store.deps(), headState: true, skip: (s) => store.seen(s) });
    expect(store.positionContext().windDownSlot(market)).toBe(535365000);
    expect(closeRows(store)).toEqual([[CLOSE_SIG, "20000", "fills_net+evt_sync"]]);
  });

  it("a StartWindDown found that way is in no source's listing: a later catch-up does not wait for it", async () => {
    const swd = variant({ onlyWindDown: true, sig: "SWDalone1111111111111111111111111111111111111111111111111111111111111111111111111111", slot: 535365000 }), clear = variant({ noWindDown: true }), store = new LocalLeanStore(":memory:");
    const { rpc } = fakeRpc([txs[0], txs[1], swd, clear], { [dex]: [txs[0].signature, txs[1].signature, CLOSE_SIG], [market]: [swd.signature, txs[1].signature, CLOSE_SIG] });
    const start = () => new Indexer({ store, rpc, programs, sources: [dex], pollMs: 60_000 }), i = start();
    await i.pass(); await i.pass();
    expect([store.seen(swd.signature), i.behind]).toEqual([true, false]);
    store.db.exec("DELETE FROM meta WHERE k LIKE 'listed:%'");
    const j = start(); await j.pass();
    expect([j.lastErr, j.behind]).toEqual(["", false]);
  });
  it("N2 no StartWindDown before the clear (real status 1 reading, windDownSlot 0): no row, no unresolved marker (only the dead_leg_cleared event, wind_down false)", async () => {
    const clear = variant({ noWindDown: true });
    const store = new LocalLeanStore(":memory:");
    complete(store);
    const { rpc } = fakeRpc([txs[0], txs[1], clear], { [dex]: [txs[0].signature, txs[1].signature, CLOSE_SIG], [market]: [txs[1].signature, CLOSE_SIG] });
    const rep = await ingestLean({ rpc, programs, sourceAddresses: [dex], limit: 100, pageToEnd: true, deps: store.deps(), headState: true });
    expect(closeRows(store)).toEqual([]);
    expect(rep.unresolved.some((u) => u.op === "ClearDeadLeg")).toBe(false); // not known to be a wind-down: only the event, wind_down false
    expect(store.events({ market, kind: "dead_leg_cleared", limit: 5 })[0]).toMatchObject({ detail: { wind_down: false } });
  });

  it("N2 a StartWindDown in the same slot as the clear (other transaction) is not told apart: no row", async () => {
    const swd = variant({ onlyWindDown: true, sig: "SWDsame1111111111111111111111111111111111111111111111111111111111111111111111111111", slot: 535365336 });
    const clear = variant({ noWindDown: true });
    const store = new LocalLeanStore(":memory:");
    complete(store);
    const { rpc } = fakeRpc([txs[0], txs[1], swd, clear], { [dex]: [txs[0].signature, txs[1].signature, CLOSE_SIG], [market]: [swd.signature, CLOSE_SIG] });
    await ingestLean({ rpc, programs, sourceAddresses: [dex], limit: 100, pageToEnd: true, deps: store.deps() });
    expect(closeRows(store)).toEqual([]);
  });

  it("N3 fresh DB: the first pass writes no close row, finishing it re-arms the re-read, the next clean pass writes the row and only then sets the flag (service sequence)", async () => {
    const store = new LocalLeanStore(":memory:");
    let rereadPending = store.startReread();
    expect(rereadPending).toBe(true);
    // pass 1 (first = true): the whole history, `backfilled` not set yet
    const first = store.getMeta("backfilled") === null;
    for (const t of txs) { await recordLeanTransaction(parsed(t), programs, noState, store.deps()); store.markSeen(t.signature, t.slot); }
    expect(closeRows(store)).toEqual([]);
    const e1 = store.endCleanFullPass(first, rereadPending); // end of pass 1, as service.ts
    expect(e1).toEqual({ reread: true, behind: true });
    expect(store.getMeta("winddown_close_v2")).toBeNull();
    expect(store.getMeta("catchup")).not.toBeNull();
    expect(store.seen(CLOSE_SIG)).toBe(false); // the close is visited again
    // pass 2 (full: catch-up)
    for (const t of txs) if (!store.seen(t.signature)) { await recordLeanTransaction(parsed(t), programs, noState, store.deps()); store.markSeen(t.signature, t.slot); }
    expect(closeRows(store)).toEqual([[CLOSE_SIG, "20000", "fills_net+evt_sync"]]);
    store.deleteMeta("catchup");
    expect(store.endCleanFullPass(false, true)).toEqual({ reread: false, behind: false });
    expect(store.startReread()).toBe(false);
  });

  it("N3 old-DB path unchanged: a clean full pass after `backfilled` finishes the re-read", () => {
    const store = new LocalLeanStore(":memory:");
    complete(store);
    expect(store.startReread()).toBe(true);
    expect(store.endCleanFullPass(false, true)).toEqual({ reread: false, behind: false });
    expect(store.getMeta("winddown_close_v2")).not.toBeNull();
  });

  it("N4 RC Split of the holder on the market: no close row (the split moved up to 4 atoms with no fill row), with or without a SyncRec", async () => {
    for (const noSync of [true, false]) {
      const store = new LocalLeanStore(":memory:");
      complete(store);
      await replay(store, txs.slice(0, 2));
      await addEvent(store, { sig: "split1", kind: "rc_split", slot: 535364000, subject: portfolio, actor: wallet, detail: { evt_split: { j: "3", q: "20000", c: "19999", holderRawBurn: "3" } } });
      await recordLeanTransaction(parsed(noSync ? variant({ noSync: true }) : txs[2]), programs, noState, store.deps());
      expect(closeRows(store), `noSync=${noSync}`).toEqual([]);
    }
  });
});
