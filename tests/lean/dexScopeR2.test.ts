/**
 * PR #581 review round 2 (N1 - N5): ownership of the dex-less ops, vault ops with their own Core CPI as evidence,
 * "ownership unknown" apart from "foreign", companion log events of a provably foreign transaction, Liquidate mode-0 account 7.
 */
import fs from "node:fs";
import path from "node:path";
import { describe, expect, it, vi } from "vitest";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});

import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { ingestLean, programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";
import type { LeanPrograms, PositionContext } from "../../src/lean/types.js";
import { PublicKey } from "@solana/web3.js";
import { coreIx, key, le64, log64, marketBytes, programs as basePrograms, stateOf, synthTx, type SynthIx } from "./synth.js";

const STACK = key("StackDex");
const FOREIGN = key("ForeignDex");
const INS = key("ZinsMod");
const VAULT = key("ZpvProg");
const scoped: LeanPrograms = { ...basePrograms, dex: STACK, insurance: new Set([INS]), vault: new Set([VAULT]) };
const [pfl, owner, mkt, mkt2, mint, vault, tokA, auth, registry] = ["Pfl", "Owner", "Mkt", "MktB", "Mint", "Vault", "TokA", "Auth", "Registry"].map(key);
const none: PositionContext = { ownerOfPortfolio: () => null, windDownSlot: () => null, netPosition: () => null, ownsAccount: () => false };

describe("N1 a StartWindDown sent alone, found by the lookback, is recorded when the store has no market_created", () => {
  const DIR = path.join(__dirname, "../fixtures/lean/winddown-devnet");
  const manifest = JSON.parse(fs.readFileSync(path.join(DIR, "manifest.json"), "utf8"));
  const programs = { ...programsFromJson(manifest.programs), dex: manifest.dex };
  const txs: any[] = fs.readFileSync(path.join(DIR, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));
  const realMkt = new Uint8Array(Buffer.from(fs.readFileSync(path.join(DIR, "market-7BYQ.b64"), "utf8"), "base64"));
  const { market, dex } = manifest;
  const CLOSE_SIG = "237TzJkuFayX4mMnoC43gmLFSoozVrCjfXNoTC6dS21gpt3ABZZej1RTMezZZXuhNq8xxdbkK4YPFvTwSmLrQGgF";
  it("the lookback's StartWindDown gives windDownSlot even though only the clear is in the dex listing", async () => {
    const core = manifest.programs.core;
    const clear = JSON.parse(JSON.stringify(txs[2]));
    const swd = JSON.parse(JSON.stringify(txs[2]));
    swd.signature = "SWDalone1111111111111111111111111111111111111111111111111111111111111111111111111111";
    swd.slot = 535365000;
    swd.tx.transaction.message.instructions = swd.tx.transaction.message.instructions.filter((i: any) => (i.programId === core && i.data === "F") || i.programId === "ComputeBudget111111111111111111111111111111");
    swd.tx.meta.innerInstructions = [];
    swd.tx.meta.logMessages = swd.tx.meta.logMessages.slice(0, 8);
    clear.tx.transaction.message.instructions = clear.tx.transaction.message.instructions.filter((i: any) => !(i.programId === core && i.data === "F"));
    clear.tx.meta.innerInstructions = [];
    const all = [swd, clear];
    const listed: Record<string, string[]> = { [dex]: [CLOSE_SIG], [market]: [swd.signature, CLOSE_SIG] };
    const rpc: RpcCall = async (method, params) => {
      if (method === "getSignaturesForAddress") {
        const sigs = (listed[params[0] as string] ?? []).map((s) => all.find((t) => t.signature === s)!).sort((a, b) => b.slot - a.slot);
        const before = (params[1] as { before?: string }).before;
        const i = before ? sigs.findIndex((x) => x.signature === before) : -1;
        return (i >= 0 ? sigs.slice(i + 1) : sigs).map((t) => ({ signature: t.signature, slot: t.slot, err: null }));
      }
      if (method === "getTransaction") { const t = all.find((x) => x.signature === params[0])!; return { ...t.tx, slot: t.slot, blockTime: t.blockTime }; }
      if (method === "getMultipleAccounts") return { value: (params[0] as string[]).map(() => ({ data: [Buffer.from(realMkt).toString("base64"), "base64"] })) };
      throw new Error("unexpected " + method);
    };
    const store = new LocalLeanStore(":memory:");
    store.setMeta("backfilled", "x");
    await ingestLean({ rpc, programs, sourceAddresses: [dex], limit: 100, pageToEnd: true, deps: store.deps(), headState: true });
    expect(store.positionContext().windDownSlot(market)).toBe(535365000);
    void leanTxFromParsed;
  });
});

describe("N2 vault ops are ours when their own Core CPI is on the stack's dex; unknown ownership is recorded apart from foreign", () => {
  const deposit = (dex: string | null): SynthIx[] => [
    { program: VAULT, depth: 1, accounts: [registry, key("Receipt"), owner, tokA, mint], data: Uint8Array.from([2, ...le64(5n), ...new Array(8).fill(0)]) },
    ...(dex ? [coreIx(6, [dex, pfl, owner, tokA, mint, vault, key("Tok")], le64(5n), 2)] : []),
  ];
  it("no evidence: skipped and listed as ownerUnknown, not as proven foreign", () => {
    const d = decodeLeanTransaction(synthTx(deposit(null), { noLogs: true }), scoped, () => undefined, none);
    expect(d.lpVaultEvents).toEqual([]);
    expect(d.foreignDex).toBe(1);
    expect(d.ownerUnknown).toEqual([{ ixIndex: 0, innerIndex: -1, program: "vault", op: 2, account: registry }]);
  });
  it("its own Core DepositCollateral CPI on the stack's dex makes it ours", () => {
    const d = decodeLeanTransaction(synthTx(deposit(STACK), { noLogs: true }), scoped, () => undefined, none);
    expect(d.lpVaultEvents).toHaveLength(1);
    expect(d.ownerUnknown).toEqual([]);
  });
  it("its Core CPI on another dex does not", () => {
    const d = decodeLeanTransaction(synthTx(deposit(FOREIGN), { noLogs: true }), scoped, () => undefined, none);
    expect(d.lpVaultEvents).toEqual([]);
  });
  it("a dex-less op with no state and no evidence is ownerUnknown; with a state naming another dex it is foreign", () => {
    const u = decodeLeanTransaction(synthTx([coreIx(14, [mkt])], { noLogs: true }), scoped, () => undefined, none);
    expect(u.ownerUnknown).toHaveLength(1);
    expect(u.ownerUnknown[0]).toMatchObject({ program: "core", op: 14, account: mkt });
    const other = new PublicKey(new Uint8Array(32).fill(8)).toBase58(), stack = new PublicKey(new Uint8Array(32).fill(9)).toBase58();
    const b = marketBytes({}); b.set(new PublicKey(other).toBytes(), 16);
    const f = decodeLeanTransaction(synthTx([coreIx(14, [mkt])], { noLogs: true }), { ...scoped, dex: stack }, stateOf({ [mkt]: { post: b } }), none);
    expect(f.foreignDex).toBe(1);
    expect(f.ownerUnknown).toEqual([]);
  });
  it("a Core op on another dex is foreign and not in ownerUnknown", () => {
    const d = decodeLeanTransaction(synthTx([coreIx(5, [FOREIGN, pfl, owner])], { noLogs: true }), scoped, () => undefined, none);
    expect(d.foreignDex).toBe(1);
    expect(d.ownerUnknown).toEqual([]);
  });
});

describe("N3 companion log events of a provably foreign transaction are not recorded", () => {
  const insEvent = (): SynthIx => ({ program: INS, depth: 1, accounts: [], data: Uint8Array.from([1]), logs: [log64(52, 5, 5, 5, 5)] });
  const dep = (dex: string) => coreIx(6, [dex, pfl, owner, tokA, mint, vault, key("Tok")], le64(5n));
  it("foreign Core instruction + insurance event: nothing", () => {
    const d = decodeLeanTransaction(synthTx([dep(FOREIGN), insEvent()]), scoped, () => undefined, none);
    expect(d.events.filter((e) => e.kind === "ins_module_event")).toEqual([]);
  });
  it("the stack's own instruction + insurance event: recorded", () => {
    const d = decodeLeanTransaction(synthTx([dep(STACK), insEvent()]), scoped, () => undefined, none);
    expect(d.events.filter((e) => e.kind === "ins_module_event")).toHaveLength(1);
  });
  it("a mixed transaction (foreign and the stack's) keeps the event", () => {
    const d = decodeLeanTransaction(synthTx([dep(FOREIGN), dep(STACK), insEvent()]), scoped, () => undefined, none);
    expect(d.events.filter((e) => e.kind === "ins_module_event")).toHaveLength(1);
  });
  it("no Core instruction at all: kept (nothing proves it foreign)", () => {
    const d = decodeLeanTransaction(synthTx([insEvent()]), scoped, () => undefined, none);
    expect(d.events.filter((e) => e.kind === "ins_module_event")).toHaveLength(1);
  });
});

describe("N4 Liquidate: account 7 is the stack's evidence only in mode 1", () => {
  const liq = (mode: number): SynthIx => coreIx(12, [STACK, mkt, pfl, tokA, mint, vault, key("Tok"), mkt2], [mode]);
  it.each([[0, false], [1, true]])("mode %i: a later StartWindDown of account 7 is %s", (mode, kept) => {
    const d = decodeLeanTransaction(synthTx([liq(mode), coreIx(14, [mkt2])], { noLogs: true }), scoped, () => undefined, none);
    expect(d.events.some((e) => e.kind === "market_winddown")).toBe(kept);
  });
});
