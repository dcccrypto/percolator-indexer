/**
 * Core repin (upstream 7c96c4eb): real transactions of the rebuilt programs ("track", and vault / reward / insurance of the
 * release ELFs for the old sizes), captured from LiteSVM: instructions, CPIs, logs and account bytes before and after.
 */
import fs from "node:fs";
import path from "node:path";
import { describe, expect, it, vi } from "vitest";

const upserts: Array<Array<{ kind: string }>> = [];
vi.mock("@percolatorct/shared", () => ({
  createLogger: () => ({ info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() }),
  captureException: vi.fn(),
  getSupabase: () => ({
    from: () => ({
      // a database still on the first lean_events migration: the kind CHECK refuses the newer kinds
      upsert: async (rows: Array<{ kind: string }>) => {
        if (rows.some((r) => r.kind === "vault_module_event" || r.kind === "unknown_instruction")) return { error: { code: "23514", message: "violates check constraint" } };
        upserts.push(rows);
        return { error: null };
      },
    }),
  }),
}));

import { decodeLeanTransaction } from "../../src/lean/decode.js";
import * as layout from "../../src/lean/layout.js";
import { programsOf, resolveLeanConfig } from "../../src/lean/config.js";
import { insertLeanEvents } from "../../src/db/insertLeanEvents.js";
import type { LeanEventRow, LeanIx, LeanPrograms, LeanTx, StateReader, TokenDelta } from "../../src/lean/types.js";

interface RawIx { programId: string; accounts: string[]; data: string; stackHeight: number }
type Snap = { owner: string; data: string } | null;
interface Raw { slot: number; feePayer: string; instructions: Array<{ ix: RawIx; inner: RawIx[] }>; logs: string[]; accounts: Record<string, { pre: Snap; post: Snap }> }

const FIX = JSON.parse(fs.readFileSync(path.join(__dirname, "fixtures/repin-track-tx.json"), "utf8")) as Record<string, Raw>;
const DEV = JSON.parse(fs.readFileSync(path.join(__dirname, "fixtures/stack-manifest.devnet.json"), "utf8"));
const TOKEN = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const hex = (h: string) => new Uint8Array(Buffer.from(h, "hex"));
const bytes = (s: Snap | undefined) => (s ? hex(s.data) : null);

function load(raw: Raw): { tx: LeanTx; states: StateReader } {
  const ix = (r: RawIx): LeanIx => ({ programId: r.programId, accounts: r.accounts, data: hex(r.data), stackHeight: r.stackHeight });
  const tokenDeltas = new Map<string, TokenDelta>();
  for (const [key, a] of Object.entries(raw.accounts)) {
    const acc = a.post ?? a.pre;
    if (acc?.owner !== TOKEN || acc.data.length !== 330) continue;
    const amount = (s: Snap) => (s ? layout.u64(hex(s.data), 64) : 0n);
    tokenDeltas.set(key, { mint: layout.keyAt(hex(acc.data), 0), owner: layout.keyAt(hex(acc.data), 32), pre: amount(a.pre), post: amount(a.post) });
  }
  return {
    tx: { signature: "sig", slot: raw.slot, blockTime: 1_700_000_000, failed: false, feePayer: raw.feePayer, signers: [raw.feePayer], instructions: raw.instructions.map((t) => ({ ...ix(t.ix), inner: t.inner.map(ix) })), tokenDeltas, logs: raw.logs },
    states: (k) => (raw.accounts[k] ? { pre: bytes(raw.accounts[k].pre), post: bytes(raw.accounts[k].post) } : undefined),
  };
}
const top = (raw: Raw) => raw.instructions[raw.instructions.length - 1].ix;
/** The programs of one captured transaction: the last top-level instruction is `module`'s; a CPI that is not the token program is Core. */
function programsFor(raw: Raw, module: "vault" | "insurance" | "reward"): LeanPrograms {
  const core = raw.instructions.flatMap((t) => t.inner).find((x) => x.programId !== TOKEN && !x.programId.startsWith("1111"))?.programId ?? "Core1111111111111111111111111111";
  return { core: new Set([core]), [module]: new Set([top(raw).programId]) };
}
function decode(name: string, module: "vault" | "insurance" | "reward", opts: { noState?: boolean; raw?: Raw } = {}) {
  const raw = opts.raw ?? FIX[name];
  const { tx, states } = load(raw);
  return decodeLeanTransaction(tx, programsFor(raw, module), opts.noState ? () => undefined : states);
}
const moduleEvents = (d: ReturnType<typeof decode>, kind: string) => d.events.filter((e) => e.kind === kind).map((e) => ({ actor: e.actor, subject: e.subject, ...(e.detail as { event: string; tag: number; fields: Record<string, string> }) }));
const accountOfSize = (name: string, size: number, magic: number) => Object.values(FIX[name].accounts).map((a) => bytes(a.post)).find((b) => b && b.length === size && layout.u32(b, 0) === magic)!;

describe("vault Op 9 (settle matured withdraw)", () => {
  const raw = () => FIX.vaultSettle;

  it("is a redemption of the receipt owner: payout from its own transfer, burn from the receipt", () => {
    const d = decode("vaultSettle", "vault");
    const a = top(raw()).accounts;
    const receipt = layout.readPvReceipt(bytes(raw().accounts[a[1]].pre))!;
    const paid = load(raw()).tx.tokenDeltas.get(a[3])!;
    expect(paid.post - paid.pre).toBeGreaterThan(0n);
    expect(d.lpVaultEvents).toEqual([expect.objectContaining({ kind: "execute_redeem", registry: a[0], user: a[2], collateralAtoms: paid.post - paid.pre, lpAmount: receipt.pendingWithdrawShares })]);
    expect(d.ignored.filter((i) => i.program === "vault")).toEqual([]);
  });

  it("without account state the burn is unknown, not guessed", () => {
    expect(decode("vaultSettle", "vault", { noState: true }).lpVaultEvents).toEqual([expect.objectContaining({ kind: "execute_redeem", lpAmount: null })]);
  });
});

describe("vault events 65 / 66", () => {
  it("names the request, its fields and the receipt owner", () => {
    const d = decode("vaultRequest", "vault");
    const [first, second] = FIX.vaultRequest.instructions.map((t) => t.ix);
    const ev = moduleEvents(d, "vault_module_event");
    expect(ev.map((e) => [e.event, e.actor, e.subject])).toEqual([["EVT_PV_REQ_WITHDRAW", first.accounts[2], first.accounts[1]], ["EVT_PV_REQ_WITHDRAW", second.accounts[2], second.accounts[1]]]);
    const receipt = bytes(FIX.vaultRequest.accounts[second.accounts[1]].post)!;
    expect(ev[1].fields).toEqual({ shares: String(layout.u64(receipt, 88)), unlockSlot: String(layout.u64(receipt, 96)), capPayout: String(layout.u64(receipt, 120)), slot: String(layout.u64(receipt, 112)) });
  });

  it("a receipt stamped with an arm epoch in bytes 4..7 is still a receipt", () => {
    const d = decode("vaultRequestStamped", "vault");
    const a = top(FIX.vaultRequestStamped).accounts;
    const receipt = bytes(FIX.vaultRequestStamped.accounts[a[1]].post)!;
    expect(layout.u32(receipt, 4)).toBeGreaterThan(0);
    expect(layout.readPvReceipt(receipt)!.pendingWithdrawShares).toBe(layout.u64(receipt, 88));
    expect(moduleEvents(d, "vault_module_event").map((e) => e.event)).toEqual(["EVT_PV_REQ_WITHDRAW"]);
  });

  it("fills the cancelled shares from event 66, with or without account state", () => {
    const d = decode("vaultCancel", "vault", { noState: true });
    const [ev] = moduleEvents(d, "vault_module_event");
    expect(ev.event).toBe("EVT_PV_CANCEL_WITHDRAW");
    const a = top(FIX.vaultCancel).accounts;
    const before = layout.u64(bytes(FIX.vaultCancel.accounts[a[1]].pre)!, 88);
    expect(ev.fields.shares).toBe(String(before));
    expect(d.lpVaultEvents).toEqual([expect.objectContaining({ kind: "cancel_redeem", lpAmount: before })]);
  });

  it("is not recorded for a vault of another dex", () => {
    const { tx, states } = load(FIX.vaultCancel);
    const p = { ...programsFor(FIX.vaultCancel, "vault"), dex: "Dex11111111111111111111111111111" };
    expect(decodeLeanTransaction(tx, p, states).events).toEqual([]);
    const ours = decodeLeanTransaction(tx, p, states, { ownerOfPortfolio: () => null, windDownSlot: () => null, netPosition: () => null, ownsAccount: () => true });
    expect(ours.events.map((e) => e.kind)).toEqual(["vault_module_event"]);
  });
});

describe("insurance: 17-byte deposit, events 55 / 56 / 57", () => {
  it("decodes the 17-byte deposit and names the withdraw queue and the forfeit", () => {
    const dep = decode("insuranceDeposit17", "insurance");
    expect(top(FIX.insuranceDeposit17).data.length).toBe(34);
    expect(moduleEvents(dep, "ins_module_event").map((e) => e.event)).toEqual(["EVT_INS_DEPOSIT"]);
    expect(dep.events.filter((e) => e.kind === "insurance_deposit")).toHaveLength(1);
    expect(dep.unresolved).toEqual([]);

    const req = top(FIX.insuranceRequest).accounts;
    expect(moduleEvents(decode("insuranceRequest", "insurance"), "ins_module_event")).toEqual([expect.objectContaining({ event: "EVT_INS_REQ_WITHDRAW", tag: 55, subject: req[1], actor: req[2] })]);
    const can = top(FIX.insuranceCancel).accounts;
    expect(moduleEvents(decode("insuranceCancel", "insurance"), "ins_module_event")).toEqual([expect.objectContaining({ event: "EVT_INS_CANCEL_WITHDRAW", tag: 56, subject: can[0], actor: can[1] })]);

    const raw = FIX.insuranceForfeit, a = top(raw).accounts;
    const [f] = moduleEvents(decode("insuranceForfeit", "insurance"), "ins_module_event");
    const shares = layout.u64(bytes(raw.accounts[a[1]].pre)!, 8);
    expect(f).toMatchObject({ event: "EVT_INS_FORFEIT", tag: 57, subject: a[1], actor: a[2] });
    expect(f.fields.shares).toBe(String(shares));
    expect(Object.keys(f.fields)).toEqual(["shares", "totalShares", "slot"]);
    expect(f.fields.slot).toBe(String(raw.slot));
  });
});

describe("unknown ops and events stay visible", () => {
  /** a captured transaction with its last top-level instruction's opcode replaced */
  const withOp = (name: string, op: string): Raw => {
    const raw = structuredClone(FIX[name]);
    top(raw).data = op + top(raw).data.slice(2);
    return raw;
  };

  it("an unknown vault or insurance opcode becomes unknown_instruction", () => {
    for (const [name, module] of [["vaultCancel", "vault"], ["insuranceForfeit", "insurance"]] as const) {
      const d = decode(name, module, { raw: withOp(name, "2a") });
      expect(d.events.filter((e) => e.kind === "unknown_instruction").map((e) => e.detail)).toEqual([expect.objectContaining({ program: module, op: 42 })]);
    }
  });

  it("an unknown core opcode is stored as well as reported", () => {
    const raw = withOp("vaultCancel", "2a");
    const { tx, states } = load(raw);
    const d = decodeLeanTransaction(tx, { core: new Set([top(raw).programId]) }, states);
    expect(d.unresolved).toHaveLength(1);
    expect(d.events.map((e) => [e.kind, (e.detail as { program: string; op: number }).op])).toEqual([["unknown_instruction", 42]]);
  });

  it("an unknown log tag is recorded as UNKNOWN with its words", () => {
    const raw = structuredClone(FIX.insuranceForfeit);
    raw.logs = raw.logs.map((l) => l.replace("Program log: 0x39,", "Program log: 0x3e7,"));
    const [ev] = moduleEvents(decode("insuranceForfeit", "insurance", { raw }), "ins_module_event");
    expect(ev).toMatchObject({ event: "UNKNOWN", tag: 999 });
    expect(Object.keys(ev.fields)).toEqual(["arg1", "arg2", "arg3", "arg4"]);
  });

  it("a database without the new kinds still gets every other row", async () => {
    const row = (kind: LeanEventRow["kind"], i: number): LeanEventRow => ({ signature: "s", ix_index: i, inner_index: -1, kind, slab_address: null, actor: null, subject: null, amount: null, detail: {}, slot: 1, block_time: null });
    await expect(insertLeanEvents([row("ins_module_event", 0), row("vault_module_event", 1), row("unknown_instruction", 2)])).resolves.toBe(1);
    expect(upserts.map((u) => u.map((r) => r.kind))).toEqual([["ins_module_event"]]);
  });
});

describe("account sizes", () => {
  it("reads the vault at 304 B and 320 B; the fields the old one lacks are 0", () => {
    const old = accountOfSize("vaultRelease", 304, layout.MAGIC.PVAULT);
    const grown = accountOfSize("vaultRequestStamped", 320, layout.MAGIC.PVAULT);
    expect(layout.readPvVault(old)).toMatchObject({ ammExitEpoch: 0n, armedPendingShares: 0n });
    const v = layout.readPvVault(grown)!;
    expect(v.ammExitEpoch).toBeGreaterThan(0n);
    expect(v.totalPendingShares).toBe(layout.u64(grown, 296));
    expect(v.dex).toBe(layout.keyAt(grown, 40));
    expect(layout.readPvVault(grown.subarray(0, 312))).toBeNull();
  });

  it("reads RewardCfg at 400 B and 408 B", () => {
    const old = accountOfSize("rewardRelease", 400, layout.MAGIC.REWARD);
    const grown = accountOfSize("rewardTrack", 408, layout.MAGIC.REWARD);
    expect(layout.readRewardCfg(old)!.marketId).toBe(0n);
    expect(layout.readRewardCfg(grown)!.marketId).toBe(layout.u64(grown, 400));
    expect(layout.readRewardCfg(grown)!.marketId).toBeGreaterThan(0n);
  });
});

describe("service config", () => {
  it("takes coreRules from the manifest, leg-v1 when missing, and refuses an unknown value", () => {
    expect(resolveLeanConfig(DEV, {}).coreRules).toBe("leg-v1");
    expect(resolveLeanConfig({ ...DEV, coreRules: "portfolio-v1" }, {}).coreRules).toBe("portfolio-v1");
    expect(() => resolveLeanConfig({ ...DEV, coreRules: "portfolio-v2" }, {})).toThrow(/coreRules/);
  });

  it("lists the vault and insurance programs: their queue ops name no dex", () => {
    const { programs, sources } = programsOf(DEV);
    expect(sources).toEqual(expect.arrayContaining([programs.vault, programs.insurance]));
  });
});
