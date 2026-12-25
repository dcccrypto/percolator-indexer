/**
 * Launcher v10 listing: a market is ours only when Core CreateMarket was reached through Launcher Op 1 LaunchMarket (creator = Op 1
 * account 2, status "unverified"); Op 3 Activate lists it (EVT_ACTIVATE 93), Op 7 / Op 9 Unverify take it back (EVT_UNVERIFY 98).
 */
import { describe, expect, it } from "vitest";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { CORE, LAUNCHER, bytes, coreIx, key, le64, log64, programs, synthTx, type SynthIx } from "./synth.js";

const cfg = key("LCfg"), record = key("LRecord"), creator = key("Creator"), perc = CORE, dex = key("Dex"), market = key("NewMkt");
const mint = key("Mint"), oracleAuth = key("OracleAuth"), split = key("SplitPda"), relayer = key("Relayer");
const noState = () => undefined;

const coreCreate = (depth: number): SynthIx =>
  coreIx(2, [dex, market, mint, oracleAuth], [...le64(30_000_000n), ...le64(1000n), ...le64(500n), ...le64(10n), ...le64(10n), ...le64(2000n), ...le64(1n << 40n), ...le64(0n), ...le64(150n), ...le64(0n)], depth);
const launch = (logs?: string[]): SynthIx => ({
  program: LAUNCHER, depth: 1, accounts: [cfg, record, creator, perc, dex, market, mint, oracleAuth, split], data: bytes(184, [1]), logs,
});

describe("Launcher LaunchMarket", () => {
  it("lists the market under the REAL creator, unverified", () => {
    const tx = synthTx([launch([log64(91, 7, 500, 10, 3)]), coreCreate(2)], { feePayer: relayer });
    const d = decodeLeanTransaction(tx, programs, noState);
    expect(d.markets).toHaveLength(1);
    expect(d.markets[0].row).toMatchObject({ slab_address: market, deployer: creator, status: "unverified" });
    expect(d.markets[0].row.deployer).not.toBe(relayer);
    const ev = d.events.find((e) => e.kind === "market_created")!;
    expect(ev).toMatchObject({ actor: creator });
    expect(ev.detail).toMatchObject({ via: "Launcher", launcher_record: record, fee_payer: relayer, listed: true });
    const l = d.events.find((e) => e.kind === "launcher_event")!;
    expect(l.detail).toMatchObject({ event: "EVT_LAUNCH", fields: { marketId: "7", protocolBps: "500", tradeFeeBps: "10", marketCount: "3" } });
  });

  it("a bare Core CreateMarket (not through the Launcher) is NOT listed as ours", () => {
    const d = decodeLeanTransaction(synthTx([coreCreate(1)]), programs, noState);
    expect(d.markets).toEqual([]);
    expect(d.events.find((e) => e.kind === "market_created")!.detail).toMatchObject({ listed: false, via: "core_direct" });
  });

  it("a Core CreateMarket under a Launcher instruction that is not LaunchMarket is refused", () => {
    const bad: SynthIx = { ...launch(), data: Uint8Array.from([6]) };
    const d = decodeLeanTransaction(synthTx([bad, coreCreate(2)]), programs, noState);
    expect(d.markets).toEqual([]);
    expect(d.unresolved[0].reason).toContain("not a well-formed LaunchMarket");
  });
});

describe("Launcher Activate / Unverify", () => {
  const activate = (logs?: string[]): SynthIx => ({ program: LAUNCHER, depth: 1, accounts: [cfg, record, market, key("AdapterCfg"), key("BufPool")], data: Uint8Array.from([3]), logs });
  it("Activate with EVT_ACTIVATE lists the market", () => {
    const d = decodeLeanTransaction(synthTx([activate([log64(93, 7, 0, 0, 0)])]), programs, noState);
    expect(d.marketStatus).toEqual([{ slab_address: market, record, status: "active", signature: "SynthSig1", slot: 100, evidence: "log" }]);
    expect(d.events.find((e) => e.kind === "market_activated")).toMatchObject({ slab_address: market, subject: record });
  });
  it("Activate whose frame has no EVT_ACTIVATE is not trusted when logs exist", () => {
    const d = decodeLeanTransaction(synthTx([activate([])]), programs, noState);
    expect(d.marketStatus).toEqual([]);
    expect(d.unresolved[0].reason).toContain("EVT_ACTIVATE");
  });
  it("without any logs the instruction alone is accepted and flagged", () => {
    const d = decodeLeanTransaction(synthTx([activate()], { noLogs: true }), programs, noState);
    expect(d.marketStatus[0]).toMatchObject({ status: "active", evidence: "ix" });
  });
  it("UnverifyMark (Op 9) and Unverify (Op 7) take the listing back", () => {
    const mark: SynthIx = { program: LAUNCHER, depth: 1, accounts: [cfg, record, market], data: Uint8Array.from([9]), logs: [log64(98, 7, 255, 1, 30_000_000)] };
    const un: SynthIx = { program: LAUNCHER, depth: 1, accounts: [cfg, record, key("OracleCfg"), key("Registry"), key("Feed")], data: Uint8Array.from([7, 0, 0]), logs: [log64(98, 7, 0, 0, 0)] };
    // a plain Unverify names only the record: the recorder's own history says which market it was made for (#577; before, its slab was null and the recorder skipped it)
    const ctx = { marketOfLauncherRecord: (r: string) => (r === record ? market : null) } as never;
    const d = decodeLeanTransaction(synthTx([mark, un]), programs, noState, ctx);
    expect(d.marketStatus.map((c) => [c.slab_address, c.record, c.status])).toEqual([[market, record, "unverified"], [market, record, "unverified"]]);
    const ev = d.events.filter((e) => e.kind === "launcher_event");
    expect(ev.map((e) => (e.detail as any).event)).toEqual(["EVT_UNVERIFY", "EVT_UNVERIFY"]);
  });
  it("Distribute logs 92 / 95 are decoded as launcher events (fee splits)", () => {
    const dist: SynthIx = { program: LAUNCHER, depth: 1, accounts: [cfg, record], data: Uint8Array.from([2]), logs: [log64(92, 50, 10, 940, 4), log64(95, 20, 20, 0, 4)] };
    const ev = decodeLeanTransaction(synthTx([dist]), programs, noState).events.filter((e) => e.kind === "launcher_event");
    expect(ev.map((e) => [(e.detail as any).event, (e.detail as any).fields])).toEqual([
      ["EVT_DISTRIBUTE", { protocolAmt: "50", bufferAmt: "10", creatorAmt: "940", distributions: "4" }],
      ["EVT_LP_SHARE", { lpAmt: "20", heldAfter: "20", toProtocolAmt: "0", distributions: "4" }],
    ]);
  });
});
