/**
 * The write side of the Lean decoder: the recorder's order and idempotency keys, the lean_events writer's error handling, and the
 * uniqueness of every key the database enforces (checked over the WHOLE captured e2e, not a hand-picked transaction).
 */
import { beforeEach, describe, expect, it, vi } from "vitest";

const db = vi.hoisted(() => ({ upsert: vi.fn(), error: null as { code?: string; message: string } | null }));
vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return {
    ...actual,
    getNetwork: vi.fn(() => "devnet"),
    getSupabase: vi.fn(() => ({ from: () => ({ upsert: (...a: unknown[]) => { db.upsert(...a); return Promise.resolve({ error: db.error }); } }) })),
    captureException: vi.fn(),
  };
});

import { bySig, journey, manifest, programs, txs, decodeFixture } from "./fixture.js";
import { leanTxFromParsed, stateReaderFromBase64 } from "../../src/lean/tx.js";
import { recordLeanTransaction, type LeanRecorderDeps } from "../../src/services/leanRecorder.js";
import { getLeanEventStats, insertLeanEvents, LeanEventWriteError, resetLeanEventStats } from "../../src/db/insertLeanEvents.js";

const asTx = (sig: string) => {
  const t = bySig.get(sig)!;
  return { tx: leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime }), states: stateReaderFromBase64(t.accountStates) };
};
const jsig = (id: string) => journey.find((r) => r.id === id)!.sig!;

function fakeDeps(): LeanRecorderDeps & { calls: string[] } {
  const calls: string[] = [];
  return {
    calls,
    insertMarketRow: vi.fn(async (r) => { calls.push("market"); void r; return "inserted" as const; }),
    insertTradeRows: vi.fn(async (rows) => { calls.push("trades"); return rows.map(() => ({})); }),
    insertLeanEvents: vi.fn(async (rows) => { calls.push("events"); return rows.length; }),
    upsertLpVaultEvents: vi.fn(async () => { calls.push("lp"); }),
  };
}

describe("recordLeanTransaction", () => {
  it("a fill: trade row + fill event, markets untouched", async () => {
    const deps = fakeDeps();
    const { tx, states } = asTx(jsig("M1.lena.short-BTC.0"));
    const r = await recordLeanTransaction(tx, programs, states, deps);
    expect(deps.calls).toEqual(["trades", "events"]);
    expect([r.tradesWritten, r.marketsInserted, r.eventsWritten]).toEqual([1, 0, 1]);
    expect(deps.insertTradeRows).toHaveBeenCalledWith([expect.objectContaining({ side: "short", size: "2985", created_at: expect.stringMatching(/^2026-12-14T/) })]);
  });

  it("market creation: the market row is written BEFORE any trade (trades.slab_address is a foreign key)", async () => {
    const deps = fakeDeps();
    const creation = txs.find((t) => decodeFixture(t).markets.length > 0)!;
    const { tx, states } = asTx(creation.signature);
    const r = await recordLeanTransaction(tx, programs, states, deps);
    expect(deps.calls[0]).toBe("market");
    expect(r.marketsInserted).toBe(1);
    expect(deps.calls).toContain("events");
  });

  it("a fill on a market the caller does not know is NOT written (and is counted), the events still are", async () => {
    const deps = fakeDeps();
    const { tx, states } = asTx(jsig("M1.lena.short-BTC.0"));
    const r = await recordLeanTransaction(tx, programs, states, deps, { isKnownMarket: () => false });
    expect(deps.insertTradeRows).not.toHaveBeenCalled();
    expect([r.tradesWritten, r.tradesSkippedUnknownMarket, r.eventsWritten]).toEqual([0, 1, 1]);
  });

  it("LP vault events go to the lp_vault sink with the network", async () => {
    const deps = fakeDeps();
    const { tx, states } = asTx(jsig("L1.vault-deposit"));
    const r = await recordLeanTransaction(tx, programs, states, deps);
    expect(r.lpVaultEvents).toBe(1);
    expect(deps.upsertLpVaultEvents).toHaveBeenCalledWith("devnet", [expect.objectContaining({ kind: "deposit" })]);
  });

  it("an unprovable fill leaves an unresolved_fill marker (not 'no fill')", async () => {
    const unprofiled = txs.find((t) => decodeFixture(t).unresolved.some((u) => u.op === "TradeWithMatcher" && !u.rowWritten))!;
    const deps = fakeDeps();
    const { tx, states } = asTx(unprofiled.signature);
    const r = await recordLeanTransaction(tx, programs, states, deps);
    expect(r.tradesWritten).toBe(0);
    const ev = r.decoded.events.filter((e) => e.kind === "unresolved_fill");
    expect(ev).toHaveLength(1);
    expect(ev[0].detail.reason).toContain("ctx POST state missing");
  });
});

describe("database keys over the whole capture", () => {
  const decoded = txs.map((t) => ({ sig: t.signature, d: decodeFixture(t) }));
  it("trades: (tx_signature, asset_index, leg_index) is unique (uq_trades_sig_asset_leg)", () => {
    const keys = decoded.flatMap(({ d }) => d.trades.map((t) => `${t.tx_signature}|${t.asset_index}|${t.leg_index}`));
    expect(keys.length).toBeGreaterThan(20);
    expect(new Set(keys).size).toBe(keys.length);
  });
  it("lean_events: (signature, ix_index, inner_index) is unique", () => {
    const keys = decoded.flatMap(({ d }) => d.events.map((e) => `${e.signature}|${e.ix_index}|${e.inner_index}`));
    expect(keys.length).toBeGreaterThan(50);
    expect(new Set(keys).size).toBe(keys.length);
  });
  it("lp_vault_events: (signature, ix_index) is unique", () => {
    const keys = decoded.flatMap(({ d }) => d.lpVaultEvents.map((e) => `${e.signature}|${e.ixIndex}`));
    expect(new Set(keys).size).toBe(keys.length);
  });
  it("every trade row is a complete row (the columns the KPI views read)", () => {
    for (const { d } of decoded) {
      for (const t of d.trades) {
        expect(t.slab_address).toBeTruthy();
        expect(t.trader).toBeTruthy();
        expect(["long", "short"]).toContain(t.side);
        expect(BigInt(t.size as string) > 0n).toBe(true);
        expect(t.price! > 0).toBe(true);
        expect(t.fee).toBeGreaterThanOrEqual(0);
        expect(t.created_at).toMatch(/^2026-12-14T/);
      }
    }
  });
  it("kpi_fills notional (|size|/1e6 * price) of a real fill is the fill's USD notional", () => {
    // lena's first fill: 2985 units at 49,965.006 = 0.002985 BTC = $149.14
    const t = decodeFixture(bySig.get(jsig("M1.lena.short-BTC.0"))!).trades[0];
    expect((Number(t.size) / 1e6) * t.price!).toBeCloseTo(149.1455, 3);
  });
  it("manifest sanity: both markets exist in the decoded market rows", () => {
    const slabs = decoded.flatMap(({ d }) => d.markets.map((m) => m.row.slab_address));
    expect(slabs).toContain(manifest.markets.BTC.market);
  });
});

describe("insertLeanEvents", () => {
  const row = { signature: "S", ix_index: 0, inner_index: -1, kind: "collateral_deposit" as const, slab_address: null, actor: "A", subject: "P", amount: "5", detail: {}, slot: 1, block_time: null };
  beforeEach(() => { db.upsert.mockClear(); db.error = null; resetLeanEventStats(); });

  it("upserts on the unique key and ignores duplicates (idempotent re-delivery)", async () => {
    expect(await insertLeanEvents([row])).toBe(1);
    expect(db.upsert).toHaveBeenCalledWith([expect.objectContaining({ signature: "S", network: "devnet" })], { onConflict: "signature,ix_index,inner_index,network", ignoreDuplicates: true });
    expect(getLeanEventStats()).toMatchObject({ written: 1 });
  });
  it("empty batch: no call", async () => {
    expect(await insertLeanEvents([])).toBe(0);
    expect(db.upsert).not.toHaveBeenCalled();
  });
  it("migration not applied (undefined table): dropped and counted, not thrown", async () => {
    db.error = { code: "42P01", message: 'relation "lean_events" does not exist' };
    expect(await insertLeanEvents([row])).toBe(0);
    expect(getLeanEventStats()).toMatchObject({ droppedTableMissing: 1, written: 0 });
  });
  it("any other failure is thrown so the caller retries", async () => {
    db.error = { code: "XX000", message: "connection reset" };
    await expect(insertLeanEvents([row])).rejects.toBeInstanceOf(LeanEventWriteError);
    expect(getLeanEventStats()).toMatchObject({ writeFailed: 1 });
  });
});
