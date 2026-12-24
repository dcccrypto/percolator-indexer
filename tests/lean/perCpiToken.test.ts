/**
 * The token cross-check is per CPI (the SPL transfer the Core call itself made), not one tx-wide vault balance change: Launcher
 * Op 2 `distribute` runs several Core ClaimReward + DepositBuffer calls through one staging token account (net 0).
 */
import { describe, expect, it } from "vitest";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { CORE, LAUNCHER, TOKEN, coreIx, key, le64, programs, splTransfer, synthTx } from "./synth.js";

const dex = key("Dex"), mktA = key("MktA"), mktB = key("MktB"), mktC = key("MktC"), mint = key("Mint");
const vault = key("DexVault"), staging = key("Staging"), auth = key("Distrib");
const claim = (mkt: string, amt: bigint) => coreIx(21, [dex, mkt, auth, mint, vault, staging, TOKEN], le64(amt), 2);
const depositBuf = (amt: bigint) => coreIx(24, [dex, mktC, auth, staging, mint, vault, TOKEN], le64(amt), 2);
const distribute = () => [
  { program: LAUNCHER, accounts: [dex], data: Uint8Array.from([2]), depth: 1 },
  claim(mktA, 0n), splTransfer(vault, staging, 500n, 3),
  claim(mktB, 0n), splTransfer(vault, staging, 300n, 3),
  depositBuf(800n), splTransfer(staging, vault, 800n, 3),
];
// staging nets 0 and so does the dex vault (-500 -300 +800): no tx-wide delta equals any one call
const deltas: Array<[string, any]> = [
  [staging, { mint, owner: auth, pre: 10n, post: 10n }],
  [vault, { mint, owner: dex, pre: 9000n, post: 9000n }],
];

describe("Launcher distribute: several Core money moves through one staging account", () => {
  it("every ClaimReward / DepositBuffer decodes with its own amount, nothing unresolved", () => {
    const d = decodeLeanTransaction(synthTx(distribute(), { tokenDeltas: deltas }), programs, () => undefined);
    expect(d.unresolved).toEqual([]);
    expect(d.events.filter((e) => e.kind === "reward_claim").map((e) => [e.slab_address, e.amount])).toEqual([[mktA, "500"], [mktB, "300"]]);
    const dep = d.events.find((e) => e.kind === "buffer_deposit")!;
    expect(dep).toMatchObject({ slab_address: mktC, amount: "800" });
    expect(dep.detail).toMatchObject({ verified_by_token_delta: true });
  });

  it("an instruction amount that disagrees with its own transfer is still refused", () => {
    const ixs = distribute();
    ixs[5] = depositBuf(801n); // instruction says 801, the transfer it made moved 800
    const d = decodeLeanTransaction(synthTx(ixs, { tokenDeltas: deltas }), programs, () => undefined);
    expect(d.events.some((e) => e.kind === "buffer_deposit")).toBe(false);
    expect(d.unresolved.map((u) => u.op)).toEqual(["DepositBuffer"]);
  });

  it("a plain single deposit with only the meta balance change still cross-checks against it", () => {
    const dep = coreIx(24, [dex, mktC, auth, staging, mint, vault, TOKEN], le64(50n), 1);
    const ok = decodeLeanTransaction(synthTx([dep], { tokenDeltas: [[vault, { mint, owner: dex, pre: 1n, post: 51n }]] }), programs, () => undefined);
    expect(ok.events.find((e) => e.kind === "buffer_deposit")!.amount).toBe("50");
    const bad = decodeLeanTransaction(synthTx([dep], { tokenDeltas: [[vault, { mint, owner: dex, pre: 1n, post: 60n }]] }), programs, () => undefined);
    expect(bad.events.some((e) => e.kind === "buffer_deposit")).toBe(false);
  });
});
void CORE;
