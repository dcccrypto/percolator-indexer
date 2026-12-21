/**
 * PR #581 review round 3: N3 companion events of a transaction proven foreign (RC Trade / LaunchMarket / insurance init / relay),
 * N2 proxy (a vault op's Core CPI counts only one level below it and only with stack heights), owner-unknown retry, N6 boot guard.
 */
import { describe, expect, it, vi } from "vitest";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});

import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { bindStoreDex } from "../../src/lean/config.js";
import { ownerUnknownGate } from "../../src/lean/unknownGate.js";
import type { LeanPrograms, PositionContext } from "../../src/lean/types.js";
import { LAUNCHER, RC, coreIx, key, le64, log64, programs as basePrograms, synthTx, type SynthIx } from "./synth.js";

const STACK = key("StackDex");
const FOREIGN = key("ForeignDex");
const INS = key("ZinsMod");
const VAULT = key("ZpvProg");
const PROXY = key("ZproxyProg");
const scoped: LeanPrograms = { ...basePrograms, dex: STACK, insurance: new Set([INS]), vault: new Set([VAULT]), launcher: new Set([LAUNCHER]) };
const [pfl, owner, mkt, mint, vault, tokA, registry, cfg] = ["Pfl", "Owner", "Mkt", "Mint", "Vault", "TokA", "Registry", "Cfg"].map(key);
const none: PositionContext = { ownerOfPortfolio: () => null, windDownSlot: () => null, netPosition: () => null, ownsAccount: () => false };
const COMPANION = ["risk_controller_event", "launcher_event", "ins_module_event", "reward_module_event", "long_tail_vault_event"];
const companion = (d: ReturnType<typeof decodeLeanTransaction>) => d.events.filter((e) => COMPANION.includes(e.kind));
const rc = (op: number, dex: string, logs: string[], depth = 1): SynthIx => ({ program: RC, depth, accounts: [cfg, key("Perc"), dex, mkt, key("Lp"), key("RxL"), key("RxS"), key("RcPda"), pfl, owner, key("Rec"), key("Sys")], data: Uint8Array.from([op]), logs });
const dep = (dex: string, depth = 1) => coreIx(6, [dex, pfl, owner, tokA, mint, vault, key("Tok")], le64(5n), depth);

describe("N3 foreign transaction: RC / launcher / insurance companion events are not recorded", () => {
  it("RC Trade on another dex (dex@2) with its Core Trade: no RC event", () => {
    const trade = coreIx(11, [FOREIGN, mkt, pfl, owner, key("PflS"), key("OwnerS")], [0, ...le64(1n), ...le64(1n)], 2);
    const d = decodeLeanTransaction(synthTx([rc(1, FOREIGN, [log64(161, 4, 10, 3, 2)]), trade], { noLogs: false }), scoped, () => undefined, none);
    expect(companion(d)).toEqual([]);
  });
  it("RC Trade on the stack's dex keeps its event", () => {
    const d = decodeLeanTransaction(synthTx([rc(1, STACK, [log64(161, 4, 10, 3, 2)])]), scoped, () => undefined, none);
    expect(companion(d).map((e) => e.kind)).toEqual(["risk_controller_event"]);
  });
  it("RC op without a dex check (SyncRec) next to a foreign Core instruction: not ours", () => {
    const d = decodeLeanTransaction(synthTx([rc(6, STACK, [log64(157, 1, 2, 3, 4)]), dep(FOREIGN)]), scoped, () => undefined, none);
    expect(companion(d)).toEqual([]);
  });
  it("Launcher LaunchMarket whose Core CreateMarket CPI is on another dex: no launcher event", () => {
    const launch: SynthIx = { program: LAUNCHER, depth: 1, accounts: [cfg, key("Record")], data: Uint8Array.from([1]), logs: [log64(92, 50, 10, 940, 4)] };
    const d = decodeLeanTransaction(synthTx([launch, coreIx(2, [FOREIGN, mkt], [], 2)]), scoped, () => undefined, none);
    expect(companion(d)).toEqual([]);
  });
  it("Launcher LaunchMarket whose Core CreateMarket CPI is on the stack's dex keeps its event", () => {
    const launch: SynthIx = { program: LAUNCHER, depth: 1, accounts: [cfg, key("Record")], data: Uint8Array.from([1]), logs: [log64(92, 50, 10, 940, 4)] };
    const d = decodeLeanTransaction(synthTx([launch, coreIx(2, [STACK, mkt], [], 2)]), scoped, () => undefined, none);
    expect(companion(d).map((e) => e.kind)).toEqual(["launcher_event"]);
  });
  const insInit = (dex: string): SynthIx => ({ program: INS, depth: 1, accounts: [key("Pool"), owner, mkt, dex, mint, key("Perc"), key("Sys")], data: Uint8Array.from([0]), logs: [log64(51, 1, 2, 3, 4)] });
  it("insurance InitPool naming another dex (dex@3) and no Core instruction: not recorded", () => {
    expect(companion(decodeLeanTransaction(synthTx([insInit(FOREIGN)]), scoped, () => undefined, none))).toEqual([]);
  });
  it("insurance InitPool naming the stack's dex keeps its event", () => {
    expect(companion(decodeLeanTransaction(synthTx([insInit(STACK)]), scoped, () => undefined, none)).length).toBe(1);
  });
  it("every dex-scoped instruction was dropped as owner-unknown: the launcher log is not recorded either", () => {
    const act: SynthIx = { program: LAUNCHER, depth: 1, accounts: [cfg, key("Record"), mkt, key("Adapter")], data: Uint8Array.from([3]), logs: [log64(93, 1, 0, 0, 1)] };
    const d = decodeLeanTransaction(synthTx([act]), scoped, () => undefined, none);
    expect(d.ownerUnknown).toHaveLength(1);
    expect(companion(d)).toEqual([]);
  });
});

describe("N2 proxy: a vault op's Core CPI counts only exactly one level below it, and only with stack heights", () => {
  const pv: SynthIx = { program: VAULT, depth: 1, accounts: [registry, key("Receipt"), owner, tokA, mint], data: Uint8Array.from([2, ...le64(5n), ...new Array(8).fill(0)]) };
  const lp = (ixs: SynthIx[]) => decodeLeanTransaction(synthTx(ixs, { noLogs: true }), scoped, () => undefined, none).lpVaultEvents.length;
  it("direct Core CPI on our dex (height 2 under a top-level vault op): ours", () => expect(lp([pv, dep(STACK, 2)])).toBe(1));
  it("PV -> proxy -> Core(ours) at height 3: not ours", () => expect(lp([pv, { program: PROXY, depth: 2, accounts: [], data: Uint8Array.from([0]) }, dep(STACK, 3)])).toBe(0));
  it("stack heights missing: not ours (decoder cannot tell the depth)", () => {
    const tx = synthTx([pv, { program: PROXY, depth: 2, accounts: [], data: Uint8Array.from([0]) }, dep(STACK, 3)], { noLogs: true });
    for (const i of tx.instructions) { delete (i as { stackHeight?: number }).stackHeight; for (const j of i.inner) delete (j as { stackHeight?: number }).stackHeight; }
    expect(decodeLeanTransaction(tx, scoped, () => undefined, none).lpVaultEvents).toEqual([]);
  });
});

describe("N2 residual: a transaction with an owner-unknown drop is read again, a bounded number of times", () => {
  it("kept open for `max` passes, then seen; a transaction without unknowns is seen at once", () => {
    const g = ownerUnknownGate(2);
    expect([g.keepOpen("a", 1), g.keepOpen("a", 1), g.keepOpen("a", 1)]).toEqual([true, true, false]);
    expect(g.keepOpen("b", 0)).toBe(false);
    expect(ownerUnknownGate(0).keepOpen("a", 1)).toBe(false);
  });
  it("the second read, with the owning row recorded, decodes the instruction (no double rows: same keys)", () => {
    const close = coreIx(14, [mkt]);
    const first = decodeLeanTransaction(synthTx([close], { noLogs: true }), scoped, () => undefined, none);
    expect(first.ownerUnknown).toHaveLength(1);
    expect(first.events).toEqual([]);
    const second = decodeLeanTransaction(synthTx([close], { noLogs: true }), scoped, () => undefined, { ...none, ownsAccount: (k) => k === mkt });
    expect(second.ownerUnknown).toEqual([]);
    expect(second.events.map((e) => e.kind)).toEqual(["market_winddown"]);
  });
});

describe("N6 boot guard: a store holds one dex", () => {
  it("a bound store refuses another dex; a fresh store binds; a store with another dex's dex_init rows is refused", () => {
    const s = new LocalLeanStore(":memory:");
    bindStoreDex(s, STACK); bindStoreDex(s, STACK);
    expect(() => bindStoreDex(s, FOREIGN)).toThrow(/belongs to another dex/);
    const t = new LocalLeanStore(":memory:");
    t.db.prepare("INSERT INTO lean_events (signature, ix_index, inner_index, kind, subject, row) VALUES ('s',0,-1,'dex_init',?,'{}')").run(FOREIGN);
    expect(() => bindStoreDex(t, STACK)).toThrow(/already holds rows of another dex/);
    bindStoreDex(t, FOREIGN);
    expect(t.getMeta("dex")).toBe(FOREIGN);
  });
});
