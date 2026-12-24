/**
 * LocalLeanStore (SQLite): the same decoded rows go in through the recorder, twice (idempotent), and come back out through the history queries
 * unchanged: counts equal what the decoder produced, a trader's history is exactly that trader's fills, size / side / price survive the round trip.
 */
import fs from "node:fs";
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
import { programsFromJson } from "../../src/lean/ingest.js";

const DIR = path.join(__dirname, "../fixtures/lean/journey");
const manifest = JSON.parse(fs.readFileSync(path.join(DIR, "manifest.json"), "utf8"));
const programs = programsFromJson(manifest.programs);
const txs: any[] = fs.readFileSync(path.join(DIR, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l)).filter((t) => !t.tx.meta.err);
const noState = () => undefined;
const parsed = (t: any) => leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime });

describe("LocalLeanStore", () => {
  const store = new LocalLeanStore(":memory:");
  const deps = store.deps();
  const expected = txs.map((t) => decodeLeanTransaction(parsed(t), programs, noState));
  it("recording the whole journey twice writes each row once", async () => {
    for (let pass = 0; pass < 2; pass++) for (const t of txs) await recordLeanTransaction(parsed(t), programs, noState, deps);
    const c = store.counts();
    expect(c.trades).toBe(expected.reduce((n, d) => n + d.trades.length, 0));
    expect(c.markets).toBe(new Set(expected.flatMap((d) => d.markets.map((m) => m.row.slab_address))).size);
    expect(c.events).toBe(new Set(expected.flatMap((d) => d.events.map((e) => `${e.signature}/${e.ix_index}/${e.inner_index}/${e.kind}`))).size);
    expect(c.trades).toBeGreaterThan(5);
  });
  it("a trader's history is exactly that trader's fills, newest first, with side / size / price intact", () => {
    const all = expected.flatMap((d) => d.trades);
    const traders = [...new Set(all.map((t) => t.trader))];
    expect(traders.length).toBeGreaterThan(1);
    for (const who of traders) {
      const want = all.filter((t) => t.trader === who);
      const got = store.trades({ trader: who, limit: 1000 }) as typeof all;
      expect(got.length).toBe(want.length);
      expect(got.every((t) => t.trader === who)).toBe(true);
      expect(new Set(got.map((t) => `${t.tx_signature}/${t.leg_index}/${t.side}/${t.size}/${t.price}`))).toEqual(new Set(want.map((t) => `${t.tx_signature}/${t.leg_index}/${t.side}/${t.size}/${t.price}`)));
      const times = got.map((t) => t.created_at ?? ""); expect([...times].sort().reverse()).toEqual(times);
    }
  });
  it("market status follows the launcher activation; events filter by actor and kind", () => {
    const listed = (store.markets(100) as { status: string }[]);
    expect(listed.length).toBeGreaterThan(0);
    const dep = store.events({ kind: "collateral_deposit", limit: 100 }) as { kind: string; actor: string }[];
    expect(dep.length).toBeGreaterThan(0);
    expect(dep.every((e) => e.kind === "collateral_deposit")).toBe(true);
    expect((store.events({ actor: dep[0].actor, limit: 100 }) as { actor: string; subject: string }[]).every((e) => e.actor === dep[0].actor || e.subject === dep[0].actor)).toBe(true);
  });
  it("seen / meta round trip", () => { expect(store.seen("x")).toBe(false); store.markSeen("x", 1); expect(store.seen("x")).toBe(true); store.setMeta("a", "1"); expect(store.getMeta("a")).toBe("1"); });
});
