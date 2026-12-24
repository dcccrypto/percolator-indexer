/**
 * Core ops that cannot move a market's trade-fee accrual must not make the fee of an RC fill "unattributable" (decode.ts
 * FEE_NEUTRAL_OPS). RC v8 buildExit bundles [Core ClearDeadLeg(LP), RC Trade] (case 1) and [RC Split, RC Trade] (case 5).
 */
import { describe, expect, it } from "vitest";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { CORE, RC, bytes, coreIx, coreTrade, key, le64, marketBytes, programs, stateOf, synthTx, type SynthIx } from "./synth.js";

const cfg = key("RcCfg"), dex = key("Dex"), mkt = key("Mkt"), lp = key("LpPfl"), rxL = key("RxL"), rxS = key("RxS");
const rcPda = key("RcPda"), takerPfl = key("TakerPfl"), takerOwner = key("TakerOwner");

const rcTrade = (): SynthIx[] => [
  { program: RC, depth: 1, accounts: [cfg, CORE, dex, mkt, lp, rxL, rxS, rcPda, takerPfl, takerOwner, key("TakerRec"), key("Sys")], data: bytes(24, [1, 0, 0, 1], [0, 0, 0, 0], le64(2_000_000n), le64(0n)) },
  coreTrade(4, 2_000_000n, 30_000_000n, { pflL: lp, ownerL: rcPda, pflS: takerPfl, ownerS: takerOwner }, 2),
];
const states = (pre: bigint, post: bigint) => stateOf({ [mkt]: { pre: marketBytes({ rewardAccrued: pre }), post: marketBytes({ rewardAccrued: post }) } });

describe("fee attribution of RC exits that bundle another Core op on the same market", () => {
  it("baseline: [RC Trade] alone resolves the fee from rewardAccrued", () => {
    const d = decodeLeanTransaction(synthTx(rcTrade(), { noLogs: true }), programs, states(1000n, 1000n + 6000n));
    expect(d.trades[0].fee).toBe(0.006);
    expect(d.unresolved).toEqual([]);
  });

  it("case 1: [Core ClearDeadLeg(LP), RC Trade] resolves", () => {
    const clear = coreIx(13, [dex, mkt, lp]);
    const d = decodeLeanTransaction(synthTx([clear, ...rcTrade()], { noLogs: true }), programs, states(1000n, 7000n));
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0].fee).toBe(0.006);
    expect(d.unresolved).toEqual([]);
  });

  it.each([
    ["Liquidate", coreIx(12, [dex, mkt, key("Victim"), key("LiqTok"), key("Mint"), key("Vault"), key("Tok")])],
    ["Deposit/WithdrawInsurance", coreIx(8, [dex, mkt, key("Auth"), key("Tok"), key("Mint"), key("Vault"), key("TokProg")], le64(5n))],
    ["Deposit/WithdrawBuffer", coreIx(24, [dex, mkt, key("Auth"), key("Tok"), key("Mint"), key("Vault"), key("TokProg")], le64(5n))],
    ["StartWindDown", coreIx(14, [mkt])],
    ["ClaimResolved", coreIx(17, [dex, mkt, takerPfl])],
    ["CloseAccount", coreIx(19, [mkt, takerOwner, takerOwner])],
  ])("a bundled %s on the same market is fee-neutral", (_n, ix) => {
    const d = decodeLeanTransaction(synthTx([ix, ...rcTrade()], { noLogs: true }), programs, states(0n, 6000n));
    expect(d.trades[0].fee).toBe(0.006);
    expect(d.unresolved.filter((u) => u.op === "Trade")).toEqual([]);
  });

  it("ClaimReward is NOT neutral (it lowers rewardAccrued): the fee stays unattributed", () => {
    const claim = coreIx(21, [dex, mkt, key("RewAuth"), key("Mint"), key("Vault"), key("Dest"), key("TokProg")], le64(0n));
    const d = decodeLeanTransaction(synthTx([claim, ...rcTrade()], { noLogs: true }), programs, states(0n, 6000n));
    expect(d.trades[0].fee).toBe(0);
    expect(d.unresolved.some((u) => u.op === "Trade" && u.rowWritten)).toBe(true);
  });

  it("case 5: [RC Split (hand-off 4 units at mark 30), RC Trade]: the Split's own hand-off fee is taken out of the delta", () => {
    const holderOwner = key("Holder"), holderPfl = key("HolderPfl");
    const split: SynthIx = { program: RC, depth: 1, accounts: [cfg, CORE, dex, mkt, lp, rxL, rxS, rcPda, holderPfl, holderOwner, key("HolderRec")], data: Uint8Array.from([13]) };
    const ho = coreTrade(2, 4_000_000n, 30_000_000n, { pflL: holderPfl, ownerL: holderOwner, pflS: rxL, ownerS: rcPda }, 2);
    // hand-off fee: ceil(ceil(4e6 * 30e6 / 1e6) * 10 / 1e4) = 120000 (buyer pays once); the RC trade's own fee: 6000
    const d = decodeLeanTransaction(synthTx([split, ho, ...rcTrade()], { noLogs: true }), programs, states(0n, 126_000n));
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0].fee).toBe(0.006);
    expect(d.unresolved).toEqual([]);
  });
});
