/**
 * sol_log_64_ tag tables are scoped by the program that emitted the line: RiskController v8 and LongTailVault v6 reuse tags
 * 161, 165-168 with different meanings (Companions/RiskController.lean :131-135, Companions/LongTailVault.lean :107-114).
 */
import { describe, expect, it } from "vitest";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import type { LeanPrograms, LeanTx } from "../../src/lean/types.js";

const CORE = "Core".padEnd(43, "1");
const RC = "RiskCtrQ".padEnd(43, "1");
const LTV = "LongTaiVaut".padEnd(43, "1");
const OTHER = "Other".padEnd(43, "1");
const programs: LeanPrograms = { core: new Set([CORE]), riskController: new Set([RC]), longTailVault: new Set([LTV]) };

const hex = (...w: number[]) => `Program log: ${w.map((x) => "0x" + x.toString(16)).join(", ")}`;
const tx = (logs: string[]): LeanTx => ({
  signature: "sig", slot: 1, blockTime: 1, failed: false, feePayer: null, signers: [], instructions: [], tokenDeltas: new Map(), logs,
});
const run = (logs: string[]) => decodeLeanTransaction(tx(logs), programs, () => undefined).events;

describe("companion sol_log_64_ tags are scoped by the emitting program", () => {
  it("tag 161 means route under RiskController and vault init under LongTailVault", () => {
    const ev = run([
      `Program ${RC} invoke [1]`, hex(161, 4, 10, 3, 2), `Program ${RC} success`,
      `Program ${LTV} invoke [1]`, hex(161, 100, 150, 5000, 1), `Program ${LTV} success`,
    ]);
    expect(ev.map((e) => [e.kind, (e.detail as any).event, (e.detail as any).program])).toEqual([
      ["risk_controller_event", "EVT_ROUTE", RC],
      ["long_tail_vault_event", "EVT_INIT", LTV],
    ]);
    expect((ev[0].detail as any).fields).toEqual({ exitCase: "4", qty: "10", lpOppositeCap: "3", takerRawBurn: "2" });
  });

  it("tags 165-168 decode differently per program", () => {
    const ev = run([
      `Program ${RC} invoke [1]`, hex(165, 1, 0, 0, 0), hex(168, 7, 1, 9, 0), `Program ${RC} success`,
      `Program ${LTV} invoke [1]`, hex(165, 5, 6, 7, 8), hex(168, 99, 0, 0, 0), `Program ${LTV} success`,
    ]);
    expect(ev.map((e) => (e.detail as any).event)).toEqual(["EVT_RXINIT", "EVT_TOPUP", "EVT_REDEEM", "EVT_ROOT"]);
  });

  it("a tag not defined for the emitting program is UNKNOWN, not mis-decoded", () => {
    // 162 (EVT_DEP_SR) exists only in LongTailVault; 153 (EVT_CRANK) only in RiskController's range
    const names = (ev: ReturnType<typeof run>) => ev.map((e) => (e.detail as any).event);
    expect(names(run([`Program ${RC} invoke [1]`, hex(162, 1, 2, 3, 4), `Program ${RC} success`]))).toEqual(["UNKNOWN"]);
    expect(names(run([`Program ${LTV} invoke [1]`, hex(152, 1, 2, 3, 4), `Program ${LTV} success`]))).toEqual(["UNKNOWN"]);
  });

  it("a CPI frame attributes the line to the inner program; an unconfigured program is ignored", () => {
    const ev = run([
      `Program ${LTV} invoke [1]`, `Program ${RC} invoke [2]`, hex(166, 1, 2, 3, 4), `Program ${RC} success`, hex(166, 8, 9, 10, 11),
      `Program ${LTV} success`,
      `Program ${OTHER} invoke [1]`, hex(161, 1, 2, 3, 4), `Program ${OTHER} success`,
    ]);
    expect(ev.map((e) => [(e.detail as any).event, (e.detail as any).program])).toEqual([["EVT_SPLIT", RC], ["EVT_JR_WD", LTV]]);
  });
});
