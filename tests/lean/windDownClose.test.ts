/**
 * F15: a position closed by a wind-down (Core StartWindDown + ClearDeadLeg, no trade) is a row in the trader's history, and the wind-down is an event.
 * Fixture: tests/fixtures/lean/winddown-devnet = the three real devnet transactions of walk-5 (21 Dec 2026): InitPortfolio, the 20000 open, and the user's Close
 * (slot 535365336: [StartWindDown, ClearDeadLeg, RiskController SyncRec]; the SyncRec log says the record went 20000 -> 0).
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it, vi } from "vitest";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});

import { LocalLeanStore } from "../../src/lean/local-store.js";
import { recordLeanTransaction } from "../../src/services/leanRecorder.js";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";
import { programsFromJson } from "../../src/lean/ingest.js";

const DIR = path.join(__dirname, "../fixtures/lean/winddown-devnet");
const manifest = JSON.parse(fs.readFileSync(path.join(DIR, "manifest.json"), "utf8"));
const programs = programsFromJson(manifest.programs);
const txs: any[] = fs.readFileSync(path.join(DIR, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));
const parsed = (t: any) => leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime });
const noState = () => undefined;
const CLOSE_SIG = "237TzJkuFayX4mMnoC43gmLFSoozVrCjfXNoTC6dS21gpt3ABZZej1RTMezZZXuhNq8xxdbkK4YPFvTwSmLrQGgF";
const { market, wallet, portfolio } = manifest;

async function replay(store: LocalLeanStore, list = txs) {
  for (const t of list) await recordLeanTransaction(parsed(t), programs, noState, store.deps());
}

describe("F15 wind-down close in the history", () => {
  it("re-ingesting the captured transactions yields the open, then a wind_down_close row, and the wind-down event", async () => {
    const store = new LocalLeanStore(":memory:");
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
    await replay(store, txs.slice(0, 2));
    const t = JSON.parse(JSON.stringify(txs[2]));
    t.tx.meta.logMessages = t.tx.meta.logMessages.map((l: string) => l.replace("0x4e20", "0x4e21"));
    await recordLeanTransaction(parsed(t), programs, noState, store.deps());
    expect((store.trades({ trader: wallet, limit: 10 }) as any[]).map((r) => r.kind)).toEqual(["trade"]);
  });

  it("a wind-down close is not counted twice when re-read (the net excludes close rows)", async () => {
    const store = new LocalLeanStore(":memory:");
    await replay(store);
    store.db.exec("DELETE FROM seen");
    await replay(store);
    expect(store.counts().trades).toBe(2);
  });

  it("an existing store gains trades.kind, old rows read as kind=trade, and the wind-down transactions are queued for a re-read", () => {
    const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "f15-")), "old.sqlite");
    const db = new DatabaseSync(file);
    db.exec(`CREATE TABLE trades (tx_signature TEXT NOT NULL, leg_index INTEGER NOT NULL, slab_address TEXT NOT NULL, trader TEXT NOT NULL, side TEXT, size TEXT, price REAL, fee REAL, is_liquidation INTEGER NOT NULL DEFAULT 0, created_at TEXT, row TEXT NOT NULL, PRIMARY KEY (tx_signature, leg_index, slab_address));
      CREATE TABLE lean_events (signature TEXT NOT NULL, ix_index INTEGER NOT NULL, inner_index INTEGER NOT NULL, kind TEXT NOT NULL, slab_address TEXT, actor TEXT, subject TEXT, amount TEXT, slot INTEGER, block_time TEXT, row TEXT NOT NULL, PRIMARY KEY (signature, ix_index, inner_index, kind));
      CREATE TABLE seen (signature TEXT PRIMARY KEY, slot INTEGER); CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT);
      INSERT INTO trades VALUES ('s1',0,'m','w','long','5',1.5,0,0,'2026-12-21T03:00:00Z','{"trader":"w","side":"long","size":"5","price":1.5}');
      INSERT INTO lean_events VALUES ('${CLOSE_SIG}',4,-1,'dead_leg_cleared','m',NULL,'p',NULL,9,NULL,'{}');
      INSERT INTO seen VALUES ('${CLOSE_SIG}',9); INSERT INTO seen VALUES ('other',8); INSERT INTO meta VALUES ('backfilled','x');`);
    db.close();
    const store = new LocalLeanStore(file);
    expect((store.db.prepare("PRAGMA table_info(trades)").all() as { name: string }[]).map((c) => c.name)).toContain("kind");
    expect(store.seen(CLOSE_SIG)).toBe(false);
    expect(store.seen("other")).toBe(true);
    expect(store.getMeta("catchup")).not.toBeNull();
    expect(store.trades({ trader: "w", limit: 5 })).toEqual([{ trader: "w", side: "long", size: "5", price: 1.5, kind: "trade" }]);
    expect(new LocalLeanStore(file).seen("other")).toBe(true); // opening again changes nothing
  });
});
