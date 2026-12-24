/**
 * Replays the transactions the APP produced on DEVNET (e2e/app-journey run-devnet.sh, captured with e2e/app-journey/capture-devnet.mts) through the decoder
 * WITHOUT account state (devnet has no surfnet profile RPC: this is the ingest.ts path). Expectations are facts the journey knew independently of the decoder:
 * who traded what (UI clicks + the SDK's reads), the relay's paid counter and Core's funding index read through the SDK at the end of the run.
 * Skipped when APP_DEVNET_FIXTURE is not set.
 */
import fs from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";
import { programsFromJson } from "../../src/lean/ingest.js";
import type { LeanDecoded } from "../../src/lean/types.js";

const DIR = process.env.APP_DEVNET_FIXTURE;
// describe.skip still runs the callback (the fixture reads below), so without the fixture register one skipped test and nothing else
const d = DIR ? describe : (name: string, _fn: () => void) => describe.skip(name, () => { it("needs APP_DEVNET_FIXTURE", () => {}); });
d("app journey on devnet: decoder replay (no account state)", () => {
  const manifest = JSON.parse(fs.readFileSync(path.join(DIR!, "manifest.json"), "utf8"));
  const facts = JSON.parse(fs.readFileSync(path.join(DIR!, "facts.json"), "utf8"));
  const programs = programsFromJson(manifest.programs);
  const txs: Array<{ signature: string; slot: number; blockTime: number; tx: any }> = fs.readFileSync(path.join(DIR!, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));
  const landed = txs.filter((t) => !t.tx.meta.err);
  const dec = new Map<string, LeanDecoded>(landed.map((t) => [t.signature, decodeLeanTransaction(leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime }), programs, () => undefined)]));
  const events = (kind: string) => landed.flatMap((t) => dec.get(t.signature)!.events.filter((e) => e.kind === kind).map((e) => ({ e, sig: t.signature })));

  it("every landed transaction decodes", () => {
    expect(landed.length).toBeGreaterThan(30);
    expect(dec.size).toBe(landed.length);
  });

  it("trades rows: the real users as traders (alice / bob), the right side and size, never a program or the RC PDA; no trade anywhere else", () => {
    expect(facts.expectedTrades.length).toBeGreaterThanOrEqual(6);
    for (const x of facts.expectedTrades) {
      const t = dec.get(x.signature)!;
      expect(t.trades, `${x.label}: ${JSON.stringify(t.unresolved)}`).toHaveLength(1);
      expect([t.trades[0].trader, t.trades[0].side, t.trades[0].size, t.trades[0].slab_address, t.trades[0].is_liquidation], x.label).toEqual([x.trader, x.side, x.qty, facts.accounts.market, false]);
      expect([facts.actors.alice, facts.actors.bob]).toContain(t.trades[0].trader);
      expect(Object.values(manifest.programs)).not.toContain(t.trades[0].trader);
    }
    const expected = new Set(facts.expectedTrades.map((x: any) => x.signature));
    for (const [sig, x] of dec) if (!expected.has(sig)) expect(x.trades, sig).toEqual([]);
  });

  it("the market is listed only at the Launcher activate: created unverified by the creator wallet, active at the activation tx", () => {
    // The activation is the last landed tx that touches the launcher record AND carries a Launcher instruction. It is NOT "the last tx that touches the record":
    // since RC v8c, InitRisk (Enable trading) reads the record as its 8th account, so the last record-touching tx is the RC's (facts.activate of older fixtures).
    const rec = facts.accounts.record, launcherId = manifest.programs.launcher;
    const touches = landed.filter((t) => t.tx.transaction.message.accountKeys.some((k: any) => (k.pubkey ?? k) === rec));
    const hasLauncherIx = (t: any) => t.tx.transaction.message.instructions.some((i: any) => i.programId === launcherId);
    const activate = touches.filter(hasLauncherIx).at(-1)!.signature;
    expect(activate).not.toBe(facts.launch);
    const created = landed.filter((t) => dec.get(t.signature)!.markets.length > 0);
    expect(created.map((t) => t.signature)).toEqual([facts.launch]);
    const m = dec.get(facts.launch)!.markets[0];
    expect([m.row.deployer, m.row.slab_address, m.row.status]).toEqual([facts.actors.creator, facts.accounts.market, "unverified"]);
    const listing = landed.filter((t) => dec.get(t.signature)!.marketStatus.length > 0);
    expect(listing.map((t) => t.signature)).toEqual([activate]);
    expect(dec.get(activate)!.marketStatus[0].status).toBe("active");
    expect(txs.find((t) => t.signature === activate)!.slot).toBeGreaterThanOrEqual(txs.find((t) => t.signature === facts.launch)!.slot);
    expect(events("market_activated").map((x) => x.sig)).toEqual([activate]);
    // the later record-touching tx (RC InitRisk, a v8c account) lists nothing and activates nothing
    for (const t of touches) if (t.signature !== facts.launch && t.signature !== activate) { expect(dec.get(t.signature)!.marketStatus, t.signature).toEqual([]); expect(dec.get(t.signature)!.markets, t.signature).toEqual([]); }
  });

  it("one relay_crank event per landed crank; funding units == the relay's paid counter == minus Core's funding index", () => {
    const ev = events("relay_crank");
    expect(ev.length).toBe(Number(facts.relayFinal.crankCount));
    let sum = 0n;
    for (const { e } of ev) { expect(e.slab_address).toBe(facts.accounts.market); sum += BigInt(e.detail.fund_units_e6 as string); }
    expect(sum).toBe(BigInt(facts.relayFinal.cumFundE6));
    expect(sum).toBe(-BigInt(facts.coreFundingNetE6Final));
    expect(sum > 0n).toBe(true);
    expect(new Set(ev.map((x) => x.e.detail.fund_sign)).size).toBe(1);
  });

  it("nothing unresolved for RC / Launcher / FeedRelay transactions that is not a documented fee gap (no account state)", () => {
    for (const [sig, x] of dec) for (const u of x.unresolved) expect(u.rowWritten && /fee/.test(u.reason), `${sig}: ${u.op} ${u.reason}`).toBe(true);
  });
});
