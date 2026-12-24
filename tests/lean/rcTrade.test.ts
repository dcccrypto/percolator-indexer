/**
 * RiskController v8 trades through the Core: RC `cpiTrade` always sends Core Op 11 mode 4, the LP side's owner is the RC PDA, so
 * the user is only named by the RC instruction that is the CPI parent (client/risk.ts `trade`: takerOwner = account 9).
 */
import { describe, expect, it } from "vitest";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { RC, CORE, bytes, coreTrade, key, le64, log64, programs, synthTx, type SynthIx } from "./synth.js";

const cfg = key("RcCfg"), perc = CORE, dex = key("Dex"), mkt = key("Mkt"), lp = key("LpPfl"), rxL = key("RxL"), rxS = key("RxS");
const rcPda = key("RcPda"), takerPfl = key("TakerPfl"), takerOwner = key("TakerOwner"), takerRec = key("TakerRec");
const noState = () => undefined;

const rcTradeIx = (buys: boolean, qty: bigint, limit = 0n, flags = 0, logs?: string[]): SynthIx => ({
  program: RC,
  depth: 1,
  accounts: [cfg, perc, dex, mkt, lp, rxL, rxS, rcPda, takerPfl, takerOwner, takerRec, key("SysProg")],
  data: bytes(24, [1, buys ? 1 : 0, 0, flags], [0, 0, 0, 0], le64(qty), le64(limit)),
  logs,
});
// cpiTrade: buyer is pflL; on a taker buy [takerPfl/takerOwner, lp/rcPda], on a taker sell [lp/rcPda, takerPfl/takerOwner]
const coreChild = (buys: boolean, qty: bigint, px: bigint) =>
  coreTrade(4, qty, px, buys ? { pflL: takerPfl, ownerL: takerOwner, pflS: lp, ownerS: rcPda } : { pflL: lp, ownerL: rcPda, pflS: takerPfl, ownerS: takerOwner }, 2);
const fillLogs = (qty: bigint, px: bigint, uf: bigint, buys: boolean) => [
  log64(161, 0, qty, 0, 0), // EVT_ROUTE
  log64(152, 5_000_000, 7_000_000, 11, 22), // gate layout
  log64(152, qty, px, uf, buys ? 1 : 0), // fill layout
];

describe("RC v8 Trade (Core Op 11 mode 4 by CPI)", () => {
  it("a taker BUY is attributed to the real user, not the RC PDA", () => {
    const tx = synthTx([rcTradeIx(true, 2_000_000n, 0n, 0, fillLogs(2_000_000n, 31_000_000n, 3n, true)), coreChild(true, 2_000_000n, 31_000_000n)]);
    const d = decodeLeanTransaction(tx, programs, noState);
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0]).toMatchObject({ trader: takerOwner, side: "long", size: "2000000", price: 31, slab_address: mkt });
    expect(d.trades[0].trader).not.toBe(rcPda);
    const fill = d.events.find((e) => e.kind === "fill")!;
    expect(fill.actor).toBe(takerOwner);
    expect(fill.detail).toMatchObject({ via: "RiskController", util_fee_bps: "3", evt_fill_px_e6: "31000000", taker_buys: true });
  });

  it("a taker SELL (ownerL = rcPda, ownerS = takerOwner) is the user's short, not the RC PDA's long", () => {
    const tx = synthTx([rcTradeIx(false, 1_500_000n, 0n, 0, fillLogs(1_500_000n, 29_000_000n, 0n, false)), coreChild(false, 1_500_000n, 29_000_000n)]);
    const d = decodeLeanTransaction(tx, programs, noState);
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0]).toMatchObject({ trader: takerOwner, side: "short", size: "1500000", price: 29 });
  });

  it("decodes both EVT_FILL layouts: the gate line is not read as the fill", () => {
    const tx = synthTx([rcTradeIx(true, 2n, 0n, 0, fillLogs(2n, 5_000_000n, 9n, true)), coreChild(true, 2n, 5_000_000n)]);
    const e = decodeLeanTransaction(tx, programs, noState).events.find((x) => x.kind === "fill")!;
    expect((e.detail as any).evt_gate).toEqual({ w_after: "5000000", n_cap: "7000000", rc_long: "11", rc_short: "22" });
    expect((e.detail as any).util_fee_bps).toBe("9");
  });

  it("works with no logs at all (instruction data only)", () => {
    const d = decodeLeanTransaction(synthTx([rcTradeIx(true, 10n), coreChild(true, 10n, 40_000_000n)], { noLogs: true }), programs, noState);
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0].trader).toBe(takerOwner);
    expect((d.events.find((e) => e.kind === "fill")!.detail as any).evt_fill_seen).toBe(false);
  });

  it("an EVT_FILL that disagrees with the executed Core Trade is refused, never half-trusted", () => {
    const tx = synthTx([rcTradeIx(true, 2n, 0n, 0, fillLogs(3n, 5_000_000n, 0n, true)), coreChild(true, 2n, 5_000_000n)]);
    const d = decodeLeanTransaction(tx, programs, noState);
    expect(d.trades).toEqual([]);
    expect(d.unresolved[0].reason).toContain("EVT_FILL");
  });

  it("a taker whose portfolio is not the one the RC passed to the Core is refused", () => {
    const bad = coreTrade(4, 2n, 5_000_000n, { pflL: key("OtherPfl"), ownerL: takerOwner, pflS: lp, ownerS: rcPda }, 2);
    const d = decodeLeanTransaction(synthTx([rcTradeIx(true, 2n), bad], { noLogs: true }), programs, noState);
    expect(d.trades).toEqual([]);
    expect(d.unresolved[0].reason).toContain("disagree");
  });

  it("a Core Trade CPI'd from a program that is not a configured RC is refused", () => {
    const other: SynthIx = { program: key("Stranger"), depth: 1, accounts: [], data: Uint8Array.from([1]) };
    const d = decodeLeanTransaction(synthTx([other, coreChild(true, 2n, 5_000_000n)], { noLogs: true }), programs, noState);
    expect(d.trades).toEqual([]);
    expect(d.unresolved[0].reason).toContain("not a configured RiskController");
  });
});

describe("RC v8 internal moves are never trades", () => {
  const drainIx = (side: number, logs?: string[]): SynthIx => ({
    program: RC, depth: 1, accounts: [cfg, perc, dex, mkt, lp, rxL, rxS, rcPda], data: Uint8Array.from([14, side]), logs,
  });
  it("Op 14 Drain (ownerL == ownerS == rcPda): rc_drain event, zero trades rows", () => {
    const child = coreTrade(4, 3n, 5_000_000n, { pflL: rxL, ownerL: rcPda, pflS: lp, ownerS: rcPda }, 2);
    const d = decodeLeanTransaction(synthTx([drainIx(1, [log64(167, 1, 3, 4, 1)]), child]), programs, noState);
    expect(d.trades).toEqual([]);
    expect(d.unresolved).toEqual([]);
    const e = d.events.filter((x) => x.kind === "rc_drain");
    expect(e).toHaveLength(1);
    expect(e[0]).toMatchObject({ slab_address: mkt, amount: "3" });
    expect(e[0].detail).toMatchObject({ landed: true, exit_case: "4", side: "long_receiver" });
  });
  it("a Drain that lands as a no-op (no Core CPI) is still an rc_drain event", () => {
    const d = decodeLeanTransaction(synthTx([drainIx(2, [log64(167, 0, 0, 1, 2)])]), programs, noState);
    expect(d.trades).toEqual([]);
    expect(d.events.find((x) => x.kind === "rc_drain")!.detail).toMatchObject({ landed: false, side: "short_receiver" });
  });
  it("Op 13 Split with top-up: rc_split + rc_topup attributed to the holder, zero trades", () => {
    const holderOwner = key("Holder"), holderPfl = key("HolderPfl");
    const split: SynthIx = {
      program: RC, depth: 1,
      accounts: [cfg, perc, dex, mkt, lp, rxL, rxS, rcPda, holderPfl, holderOwner, key("HolderRec"), key("HolderTok"), key("Mint"), key("Vault"), key("TokProg")],
      data: Uint8Array.from([13]),
      logs: [log64(168, 40, 1, 40, 0), log64(166, 3, 5, 4, 2)],
    };
    const dep: SynthIx = { program: CORE, depth: 2, accounts: [dex, rxL, rcPda, key("HolderTok"), key("Mint"), key("Vault"), key("TokProg")], data: Uint8Array.from([6, ...le64(40)]) };
    const ho = coreTrade(2, 3n, 5_000_000n, { pflL: holderPfl, ownerL: holderOwner, pflS: rxL, ownerS: rcPda }, 2);
    const d = decodeLeanTransaction(synthTx([split, dep, ho]), programs, noState);
    expect(d.trades).toEqual([]);
    expect(d.unresolved).toEqual([]);
    expect(d.events.find((x) => x.kind === "rc_split")).toMatchObject({ actor: holderOwner, subject: holderPfl, amount: "3" });
    expect(d.events.find((x) => x.kind === "rc_topup")).toMatchObject({ actor: holderOwner, amount: "40" });
    expect(d.events.some((x) => x.kind === "collateral_deposit")).toBe(false);
  });
});

describe("Core Op 11 bilateral modes 2 / 3 / 4 (direct, both owners sign)", () => {
  const A = { pflL: key("PflA"), ownerL: key("OwnerA"), pflS: key("PflB"), ownerS: key("OwnerB") };
  const run = (mode: number) => decodeLeanTransaction(synthTx([coreTrade(mode, 7n, 2_000_000n, A)], { noLogs: true }), programs, noState);
  it.each([
    [2, "short"], // long hand-off: pflL's owner sells the long to pflS
    [3, "long"], // short hand-off: pflL's owner buys back (hands over its short)
    [4, "long"], // netted: pflL is the buyer
  ])("mode %i: row is pflL's owner, side %s", (mode, side) => {
    const d = run(mode);
    expect(d.unresolved.filter((u) => !u.rowWritten)).toEqual([]);
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0]).toMatchObject({ trader: A.ownerL, side, size: "7", price: 2 });
  });
  it("mode 5 is not a Core mode", () => {
    expect(run(5).trades).toEqual([]);
  });
});
