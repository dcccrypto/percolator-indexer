/**
 * Replays the transactions of the RC v8 / Launcher v10 / FeedRelay v3 local journey (e2e/journey run-journey.sh; captured with
 * e2e/m2/capture-fixture.mts) through the decoder, twice: with the exact pre/post account bytes surfpool recorded, and with NO account
 * state (what src/lean/ingest.ts has on a plain RPC). Expectations come from facts the journey knew independently of the decoder
 * (facts.json: who traded what from the step labels and the tx signers, the Core funding index and the relay paid counter read through
 * the SDK, the Dex fee total in every account snapshot, the journey's own per-landing funding units from run.log).
 * The fixture directory can be swapped with M2_JOURNEY_FIXTURE to replay another capture of the same shape.
 */
import fs from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { leanTxFromParsed, stateReaderFromBase64 } from "../../src/lean/tx.js";
import { programsFromJson } from "../../src/lean/ingest.js";
import type { LeanDecoded } from "../../src/lean/types.js";

const DIR = process.env.M2_JOURNEY_FIXTURE ?? path.join(__dirname, "../fixtures/lean/journey");
const manifest = JSON.parse(fs.readFileSync(path.join(DIR, "manifest.json"), "utf8"));
const facts = JSON.parse(fs.readFileSync(path.join(DIR, "facts.json"), "utf8"));
const programs = programsFromJson(manifest.programs);
const txs: Array<{ signature: string; slot: number; blockTime: number; tx: any; accountStates: any }> = fs.readFileSync(path.join(DIR, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));
const label = new Map<string, string>(facts.txs.map((t: any) => [t.signature, t.label]));
const asTx = (t: (typeof txs)[number]) => leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime });
const landed = txs.filter((t) => !t.tx.meta.err);
const withState = new Map<string, LeanDecoded>(landed.map((t) => [t.signature, decodeLeanTransaction(asTx(t), programs, stateReaderFromBase64(t.accountStates))]));
const noState = new Map<string, LeanDecoded>(landed.map((t) => [t.signature, decodeLeanTransaction(asTx(t), programs, () => undefined)]));
const atoms = (fee: number) => BigInt(Math.round(fee * 1e6));
const allOf = (m: Map<string, LeanDecoded>) => [...m.values()];
const events = (m: Map<string, LeanDecoded>, kind: string) => landed.flatMap((t) => m.get(t.signature)!.events.filter((e) => e.kind === kind).map((e) => ({ e, sig: t.signature })));

describe.each([["with pre/post account state", withState], ["no account state (ingest.ts path)", noState]] as const)("journey replay: %s", (_n, dec) => {
  const state = dec === withState;

  it("every landed transaction decodes", () => {
    expect(landed.length).toBeGreaterThan(40);
    expect(dec.size).toBe(landed.length);
  });

  it("trades rows: the real user as trader, the right side and size, never the RC PDA", () => {
    expect(facts.expectedTrades.length).toBeGreaterThanOrEqual(6);
    for (const x of facts.expectedTrades) {
      const d = dec.get(x.signature)!;
      expect(d.trades, `${x.label}: ${JSON.stringify(d.unresolved)}`).toHaveLength(1);
      const t = d.trades[0];
      expect(t.trader, x.label).toBe(x.trader);
      expect(t.side, x.label).toBe(x.side);
      expect(t.size, x.label).toBe(x.qty);
      expect(t.slab_address).toBe(facts.accounts.market);
      expect(t.is_liquidation).toBe(false);
      // the trader signed the tx (Core needs the owner) and is none of the RC program, its accounts or any configured program
      const ixAccts = new Set(txs.find((q) => q.signature === x.signature)!.tx.transaction.message.instructions.flatMap((i: any) => i.accounts ?? []));
      expect(ixAccts.has(t.trader)).toBe(true);
      expect(Object.values(manifest.programs)).not.toContain(t.trader);
      expect([facts.actors.alice, facts.actors.bob]).toContain(t.trader);
    }
  });

  it("no trades row anywhere else (setup, deposits, cranks, withdrawals, refresh)", () => {
    const expected = new Set(facts.expectedTrades.map((x: any) => x.signature));
    for (const [sig, d] of dec) if (!expected.has(sig)) expect(d.trades, label.get(sig)).toEqual([]);
    expect(allOf(dec).reduce((a, d) => a + d.trades.length, 0)).toBe(facts.expectedTrades.length);
  });

  it("the market is listed only at the Launcher activate, deployer = the creator wallet", () => {
    const created = landed.filter((t) => dec.get(t.signature)!.markets.length > 0);
    expect(created.map((t) => t.signature)).toEqual([facts.launch]);
    const m = dec.get(facts.launch)!.markets[0];
    expect(m.row.deployer).toBe(facts.actors.creator);
    expect(m.row.deployer).not.toBe(facts.actors.payer);
    expect(m.row.slab_address).toBe(facts.accounts.market);
    expect(m.row.status).toBe("unverified");
    const listing = landed.filter((t) => dec.get(t.signature)!.marketStatus.length > 0);
    expect(listing.map((t) => t.signature)).toEqual([facts.activate]);
    const s = dec.get(facts.activate)!.marketStatus[0];
    expect(s.status).toBe("active");
    expect(s.slab_address ?? facts.accounts.market).toBe(facts.accounts.market);
    expect(txs.find((t) => t.signature === facts.activate)!.slot).toBeGreaterThanOrEqual(txs.find((t) => t.signature === facts.launch)!.slot);
    expect(events(dec, "market_activated").map((x) => x.sig)).toEqual([facts.activate]);
  });

  it("one relay_crank event per landed crank; funding units == the relay paid counter == the Core funding index", () => {
    const ev = events(dec, "relay_crank");
    expect(ev.length).toBe(Number(facts.relayFinal.crankCount));
    let sum = 0n;
    for (const { e } of ev) {
      expect(e.slab_address).toBe(facts.accounts.market);
      expect(e.detail.funded).toBe(BigInt(e.detail.fund_units_e6 as string) > 0n);
      sum += BigInt(e.detail.fund_units_e6 as string);
    }
    expect(sum).toBe(BigInt(facts.relayFinal.cumFundE6));
    expect(sum).toBe(-BigInt(facts.coreFundingNetE6Final)); // longs paid: Core's index is negative by exactly what the relay paid
    if (facts.landingFundE6) {
      // the journey's own per-landing units (its S4 checks), in order
      const funded = ev.map((x) => x.e.detail.fund_units_e6 as string).filter((u) => u !== "0");
      expect(funded.slice(0, facts.landingFundE6.length)).toEqual(facts.landingFundE6.map((l: any) => l.fundE6));
    }
    expect(new Set(ev.map((x) => x.e.detail.fund_sign)).size).toBe(1);
  });

  it("nothing unresolved for RC / Launcher / FeedRelay transactions that is not a documented fee gap", () => {
    for (const [sig, d] of dec) {
      for (const u of d.unresolved) expect(u.rowWritten && (state ? false : /fee/.test(u.reason)), `${label.get(sig)}: ${u.op} ${u.reason}`).toBe(true);
    }
  });

  it("the only ignored FeedRelay lines are InitRelay's EVT_HALT (a mode, not a halt), EVT_CRANK (recorded from the Core ix) and a live EVT_HOLD (the Launcher UI cranks in the InitRelay tx, which holds by design)", () => {
    for (const d of dec.values()) for (const i of d.ignored.filter((q) => q.program === "relay")) expect(i.name).toMatch(/^(EVT_HALT \(InitRelay\)|EVT_CRANK \(recorded|EVT_HOLD \(live)/);
  });
});

describe("journey replay: fees", () => {
  it("with state: the fee of every fill is the Core market's fee delta; the totals equal the Dex fee deltas of the snapshots", () => {
    const expected = facts.expectedTrades as any[];
    const feeAt = (lbl: RegExp) => facts.dexTotalRewards.find((s: any) => lbl.test(s.label));
    const sumOf = (xs: any[]) => xs.reduce((a, x) => a + atoms(withState.get(x.signature)!.trades[0].fee), 0n);
    const opens = expected.filter((x) => x.label.startsWith("3."));
    const closes = expected.filter((x) => x.label.startsWith("5."));
    expect(sumOf(opens)).toBe(BigInt(feeAt(/^after-3/).totalRewards) - BigInt(feeAt(/^before-3/).totalRewards));
    expect(sumOf(closes)).toBe(BigInt(feeAt(/^after-5/).totalRewards) - BigInt(feeAt(/^before-5/).totalRewards));
    // (the Dex total is cumulative on a simnet that ran earlier markets: compare the delta over this run)
    expect(sumOf(expected)).toBe(BigInt(facts.dexTotalRewards[facts.dexTotalRewards.length - 1].totalRewards) - BigInt(feeAt(/^before-3/).totalRewards));
    for (const x of expected) expect(withState.get(x.signature)!.events.find((e) => e.kind === "fill")!.detail.fee_provenance).toBe("market_reward_accrued_delta");
  });

  it("no state: every row survives, only the fee is a flagged gap", () => {
    for (const x of facts.expectedTrades as any[]) {
      const a = withState.get(x.signature)!.trades[0], b = noState.get(x.signature)!.trades[0];
      expect({ ...b, fee: 0 }).toEqual({ ...a, fee: 0 });
      const u = noState.get(x.signature)!.unresolved;
      expect(u.length).toBeGreaterThan(0);
      expect(u.every((q) => q.rowWritten)).toBe(true);
    }
  });
});
