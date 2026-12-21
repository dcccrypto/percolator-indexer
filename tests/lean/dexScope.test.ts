/**
 * Audit I-1: the indexer lists every transaction that NAMES the stack's Dex account, and a Core instruction was accepted on its
 * program id alone. A transaction on a FOREIGN Dex (same Core program) that merely lists the stack's Dex as an extra read-only
 * account must record nothing. Every Core op that carries a dex account is compared at its ABI position; the four ops without
 * one (UpdateOracle 4, StartWindDown 14, CloseAccount 19, SetPortfolioMatcher 22) are accepted only for an account the stack is
 * known to own (same-transaction evidence, the account state's own dex field, or the recorded history).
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
import { leanTxFromParsed, stateReaderFromBase64 } from "../../src/lean/tx.js";
import { programsOf } from "../../src/lean/config.js";
import { PublicKey } from "@solana/web3.js";
import { recordLeanTransaction } from "../../src/services/leanRecorder.js";
import type { LeanDecoded, LeanPrograms, LeanTx, PositionContext } from "../../src/lean/types.js";
import { CORE, RC, RELAY, TOKEN, bytes, coreIx, coreTrade, key, le64, marketBytes, programs as basePrograms, splTransfer, stateOf, synthTx, type SynthIx } from "./synth.js";

const STACK = key("StackDex");
const FOREIGN = key("ForeignDex");
const scoped: LeanPrograms = { ...basePrograms, dex: STACK };
const total = (d: LeanDecoded) => d.trades.length + d.markets.length + d.marketStatus.length + d.events.length + d.lpVaultEvents.length + d.unresolved.length + d.ignored.length;
const rows = (d: LeanDecoded) => ({ trades: d.trades, markets: d.markets, events: d.events, unresolved: d.unresolved, ignored: d.ignored });

const [pfl, owner, pflS, ownerS, mkt, mint, vault, tokA, auth, admin] = ["Pfl", "Owner", "PflS", "OwnerS", "Mkt", "Mint", "Vault", "TokA", "Auth", "Admin"].map(key);
const pool = (dex: string) => [dex, mkt, auth, tokA, mint, vault, TOKEN];

/** every Core op the indexer decodes whose first account is the dex, as an instruction list on `dex` */
const DEX_FIRST_OPS: Array<[string, number, (dex: string) => SynthIx[]]> = [
  ["InitDex 0", 0, (dex) => [coreIx(0, [dex, admin, mint, vault], [1, 6, 0, ...le64(2_039_280n)])]],
  ["CreateMarket 2", 2, (dex) => [coreIx(2, [dex, mkt, mint, auth], new Array(80).fill(0))]],
  ["InitPortfolio 5", 5, (dex) => [coreIx(5, [dex, pfl, owner])]],
  ["DepositCollateral 6", 6, (dex) => [coreIx(6, [dex, pfl, owner, tokA, mint, vault, TOKEN], le64(5n))]],
  ["WithdrawCollateral 7", 7, (dex) => [coreIx(7, [dex, pfl, owner, tokA, mint, vault, TOKEN], le64(5n))]],
  ["DepositInsurance 8", 8, (dex) => [coreIx(8, pool(dex), le64(5n))]],
  ["WithdrawInsurance 9", 9, (dex) => [coreIx(9, pool(dex), le64(5n))]],
  ["RefreshLeg 10", 10, (dex) => [coreIx(10, [dex, mkt, pfl])]],
  ["Trade 11", 11, (dex) => [coreTrade(0, 1_000_000n, 30_000_000n, { dex, market: mkt, pflL: pfl, ownerL: owner, pflS, ownerS })]],
  ["Liquidate 12", 12, (dex) => [coreIx(12, [dex, mkt, pfl, tokA, mint, vault, TOKEN])]],
  ["ClearDeadLeg 13", 13, (dex) => [coreIx(13, [dex, mkt, pfl])]],
  ["ResolveMarket 16", 16, (dex) => [coreIx(16, [dex, mkt])]],
  ["ClaimResolved 17", 17, (dex) => [coreIx(17, [dex, mkt, pfl])]],
  ["ClaimReward 21", 21, (dex) => [coreIx(21, [dex, mkt, auth, mint, vault, tokA, TOKEN], le64(5n)), splTransfer(vault, tokA, 5n, 2)]],
  ["TradeWithMatcher 23", 23, (dex) => [coreIx(23, [dex, pfl, owner, pflS, key("Matcher"), key("MCtx"), mkt], [1, 0, 1, ...le64(1_000_000n), ...le64(30_000_000n)])]],
  ["DepositBuffer 24", 24, (dex) => [coreIx(24, pool(dex), le64(5n))]],
  ["WithdrawBuffer 25", 25, (dex) => [coreIx(25, pool(dex), le64(5n))]],
];

/** a transaction of a foreign Dex that lists the stack's Dex as an extra read-only account of the same instruction */
const withStackExtra = (ixs: SynthIx[]): SynthIx[] => ixs.map((x) => (x.program === CORE ? { ...x, accounts: [...x.accounts, STACK] } : x));

describe("I-1 a Core instruction of another Dex that names the stack's Dex records nothing", () => {
  it.each(DEX_FIRST_OPS)("%s on a foreign dex (stack dex as an extra account): no row of any kind", (_n, _op, build) => {
    const d = decodeLeanTransaction(synthTx(withStackExtra(build(FOREIGN)), { noLogs: true }), scoped, () => undefined);
    expect(rows(d)).toEqual({ trades: [], markets: [], events: [], unresolved: [], ignored: [] });
    expect(d.foreignDex).toBeGreaterThan(0);
  });

  it.each(DEX_FIRST_OPS)("%s on the stack's dex: still decoded (same output as with no dex configured)", (_n, _op, build) => {
    const tx = () => synthTx(build(STACK), { noLogs: true });
    const d = decodeLeanTransaction(tx(), scoped, () => undefined);
    expect(total(d)).toBeGreaterThan(0);
    expect(d.foreignDex).toBe(0);
    const unscoped = decodeLeanTransaction(tx(), basePrograms, () => undefined);
    expect(JSON.stringify(rows(d), (_k, v) => (typeof v === "bigint" ? v.toString() : v))).toBe(JSON.stringify(rows(unscoped), (_k, v) => (typeof v === "bigint" ? v.toString() : v)));
  });

  it("a mixed transaction records only the stack's instruction, and a foreign Trade does not count toward the stack market's fee attribution", () => {
    const foreignTrade = coreTrade(0, 3_000_000n, 30_000_000n, { dex: FOREIGN, market: mkt, pflL: key("FPfl"), ownerL: key("FOwner"), pflS: key("FPflS"), ownerS: key("FOwnerS") });
    const ourTrade = coreTrade(0, 1_000_000n, 30_000_000n, { dex: STACK, market: mkt, pflL: pfl, ownerL: owner, pflS, ownerS });
    const states = stateOf({ [mkt]: { pre: marketBytes({ rewardAccrued: 0n }), post: marketBytes({ rewardAccrued: 3_000n }) } });
    const d = decodeLeanTransaction(synthTx([{ ...foreignTrade, accounts: [...foreignTrade.accounts, STACK] }, ourTrade], { noLogs: true }), scoped, states);
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0].trader).toBe(owner);
    expect(d.trades[0].fee).toBe(0.003); // attributed: the foreign instruction is not a second fee-affecting touch
    expect(d.foreignDex).toBe(1);
  });

  it("a foreign Trade that names the stack's dex at a NON-dex position is still foreign (only the dex position counts)", () => {
    const t = coreTrade(0, 1_000_000n, 30_000_000n, { dex: FOREIGN, market: STACK, pflL: pfl, ownerL: owner, pflS, ownerS: STACK });
    const d = decodeLeanTransaction(synthTx([t], { noLogs: true }), scoped, () => undefined);
    expect(total(d)).toBe(0);
  });

  it("a Trade reached by CPI (RC Op 1) is scoped by its own dex account too", () => {
    const cfg = key("RcCfg"), rcPda = key("RcPda"), tp = key("TakerPfl"), to = key("TakerOwner"), lp = key("LpPfl");
    const rc = (dex: string): SynthIx[] => [
      { program: RC, depth: 1, accounts: [cfg, CORE, dex, mkt, lp, key("RxL"), key("RxS"), rcPda, tp, to, key("TakerRec"), key("Sys")], data: bytes(24, [1, 0, 0, 1], [0, 0, 0, 0], le64(2_000_000n), le64(0n)) },
      coreTrade(4, 2_000_000n, 30_000_000n, { dex, market: mkt, pflL: lp, ownerL: rcPda, pflS: tp, ownerS: to }, 2),
    ];
    expect(decodeLeanTransaction(synthTx(rc(STACK), { noLogs: true }), scoped, () => undefined).trades).toHaveLength(1);
    const d = decodeLeanTransaction(synthTx(rc(FOREIGN), { noLogs: true }), scoped, () => undefined);
    expect(rows(d)).toEqual({ trades: [], markets: [], events: [], unresolved: [], ignored: [] });
  });

  it("RiskController Drain / Split of another dex (dex = account 2) record no rc_* event", () => {
    const cfg = key("RcCfg");
    const split = (dex: string): SynthIx => ({ program: RC, depth: 1, accounts: [cfg, CORE, dex, mkt, key("Lp"), key("RxL"), key("RxS"), key("RcPda"), pfl, owner, key("Rec")], data: Uint8Array.from([13]) });
    const drain = (dex: string): SynthIx => ({ program: RC, depth: 1, accounts: [cfg, CORE, dex, mkt, key("Lp"), key("RxL"), key("RxS"), key("RcPda")], data: Uint8Array.from([14, 1]) });
    for (const mk of [split, drain]) {
      expect(decodeLeanTransaction(synthTx([mk(STACK)], { noLogs: true }), scoped, () => undefined).events.map((e) => e.kind)).toHaveLength(1);
      const d = decodeLeanTransaction(synthTx([{ ...mk(FOREIGN), accounts: [...mk(FOREIGN).accounts, STACK] }], { noLogs: true }), scoped, () => undefined);
      expect(d.events).toEqual([]);
      expect(d.foreignDex).toBe(1);
    }
  });

  it("no dex configured (CLI / tests): nothing is scoped and foreignDex is 0", () => {
    const d = decodeLeanTransaction(synthTx(DEX_FIRST_OPS[2][2](FOREIGN), { noLogs: true }), basePrograms, () => undefined);
    expect(d.events).toHaveLength(1);
    expect(d.foreignDex).toBe(0);
  });
});

describe("I-1 the ops without a dex account (UpdateOracle 4, StartWindDown 14, CloseAccount 19, SetPortfolioMatcher 22)", () => {
  const ours = (...known: string[]): PositionContext => ({ ownerOfPortfolio: () => null, windDownSlot: () => null, netPosition: () => null, ownsAccount: (k) => known.includes(k) });
  const cases: Array<[string, SynthIx[], string]> = [
    ["StartWindDown 14", [coreIx(14, [mkt])], mkt],
    ["CloseAccount 19", [coreIx(19, [pfl, owner, owner])], pfl],
    ["SetPortfolioMatcher 22", [coreIx(22, [pfl, owner, key("MCtx")])], pfl],
  ];
  const relayCrank = (): SynthIx[] => [
    { program: RELAY, depth: 1, accounts: [key("RelCfg"), mkt, key("Src"), key("RelPda"), CORE, key("Root")], data: Uint8Array.from([3]) },
    coreIx(4, [mkt, key("RelPda")], [...le64(30_000_000n), 0, ...le64(0n)], 2),
  ];

  it.each(cases)("%s: an account the stack is not known to own is skipped (no store, or the store does not know it)", (_n, ixs) => {
    for (const ctx of [undefined, ours()]) {
      const d = decodeLeanTransaction(synthTx(ixs, { noLogs: true }), scoped, () => undefined, ctx);
      expect(rows(d)).toEqual({ trades: [], markets: [], events: [], unresolved: [], ignored: [] });
      expect(d.foreignDex).toBe(1);
    }
  });

  it.each(cases)("%s: recorded when the history knows the account", (_n, ixs, account) => {
    const d = decodeLeanTransaction(synthTx(ixs, { noLogs: true }), scoped, () => undefined, ours(account));
    expect(d.events.length).toBe(1);
    expect(d.foreignDex).toBe(0);
  });

  it("the relay's Core UpdateOracle (crank) follows the same rule", () => {
    const skipped = decodeLeanTransaction(synthTx(relayCrank(), { noLogs: true }), scoped, () => undefined, ours());
    expect(skipped.events.filter((e) => e.kind === "relay_crank")).toEqual([]);
    const kept = decodeLeanTransaction(synthTx(relayCrank(), { noLogs: true }), scoped, () => undefined, ours(mkt));
    expect(kept.events.filter((e) => e.kind === "relay_crank")).toHaveLength(1);
  });

  it("same-transaction evidence: InitPortfolio on the stack's dex, then SetPortfolioMatcher of that portfolio", () => {
    const d = decodeLeanTransaction(synthTx([coreIx(5, [STACK, pfl, owner]), coreIx(22, [pfl, owner, key("MCtx")])], { noLogs: true }), scoped, () => undefined, ours());
    expect(d.events.map((e) => e.kind)).toEqual(["portfolio_open", "matcher_bound"]);
    // the portfolio of a FOREIGN InitPortfolio is not made ours by a stack instruction that does not name it
    const f = decodeLeanTransaction(synthTx([coreIx(5, [FOREIGN, pfl, owner, STACK]), coreIx(22, [pfl, owner, key("MCtx")])], { noLogs: true }), scoped, () => undefined, ours());
    expect(f.events).toEqual([]);
  });

  it("the account's own state decides when it is readable: a market of another dex is skipped, the stack's is kept", () => {
    const mktOf = (dexKey: string) => { const b = marketBytes({}); b.set(new PublicKey(dexKey).toBytes(), 16); return b; };
    const stackDex = new PublicKey(new Uint8Array(32).fill(9)).toBase58(), otherDex = new PublicKey(new Uint8Array(32).fill(8)).toBase58();
    const p: LeanPrograms = { ...basePrograms, dex: stackDex };
    const tx = () => synthTx([coreIx(14, [mkt])], { noLogs: true });
    expect(decodeLeanTransaction(tx(), p, stateOf({ [mkt]: { post: mktOf(stackDex) } })).events).toHaveLength(1);
    const f = decodeLeanTransaction(tx(), p, stateOf({ [mkt]: { post: mktOf(otherDex) } }), ours(mkt)); // the store's belief does not outvote the account's own dex
    expect(f.events).toEqual([]);
    expect(f.foreignDex).toBe(1);
  });
});

describe("I-1 service wiring", () => {
  it("programsOf hands the stack's dex to the decoder, and programsFromJson accepts it", () => {
    const stack = { dex: "HewiCeFzx2UZ39Kd72cMkm7n25fiC2DNjetYpGp484Aj", programs: { percolator: { id: "ASMcbk6m69zce6Y1NdvKCHy5XdxXMsteKmCR8fxaMHPF" }, percolator_vault: { id: "6NFyDeuZUToedBjPZn69DsRGKjus7VCjFh6k8XpCHcJT" }, insurance_module: { id: "Cat9nbM1kfpgbWMWinyfgm9DzRKjmictaMccKMFtAgYq" }, reward_module: { id: "2JFVCF2iEar7rwDpJa9joxKkGAzFYoCaX3VScQmWZoe2" }, launcher: { id: "9V3m2Vcn23C8HkeB6gHMrsDJFHmULwUEKoD8kRu6TJ3W" }, feed_relay: { id: "APbXtFELmuKaQD6u6Wx8hN1bbzYyrmfRo1omHpenWDkP" }, risk_controller: { id: "NOT_DEPLOYED" } } };
    const p = programsOf(stack);
    expect(p.dex).toBe(stack.dex);
    expect(programsFromJson({ ...p.programs, dex: p.dex }).dex).toBe(stack.dex);
    expect(() => programsFromJson({ core: [CORE], dex: 5 })).toThrow(/dex/);
  });
});

// ------------------------------------------------------------------------------------------------ real captures
const FIX = path.join(__dirname, "../fixtures/lean");
interface Cap { signature: string; slot: number; blockTime: number; tx: any; accountStates?: any }
const load = (dir: string) => {
  const manifest = JSON.parse(fs.readFileSync(path.join(FIX, dir, "manifest.json"), "utf8"));
  const txs: Cap[] = fs.readFileSync(path.join(FIX, dir, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l)).filter((t: Cap) => !t.tx.meta.err);
  return { manifest, txs };
};
const asTx = (t: Cap): LeanTx => leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime });
const json = (o: unknown) => JSON.stringify(o, (_k, v) => (typeof v === "bigint" ? v.toString() : v));
const dump = (s: LocalLeanStore) => json({
  trades: s.db.prepare("SELECT row FROM trades ORDER BY tx_signature, leg_index, slab_address").all(),
  markets: s.db.prepare("SELECT row FROM markets ORDER BY slab_address").all(),
  events: s.db.prepare("SELECT row FROM lean_events ORDER BY signature, ix_index, inner_index, kind").all(),
  lp: s.db.prepare("SELECT row FROM lp_vault_events ORDER BY signature, ix_index").all(),
});

describe.each([["m1-local", true], ["journey", false], ["winddown-devnet", false]] as const)("I-1 real capture %s: configuring the stack's dex changes nothing it recorded", (dir, withState) => {
  const { manifest, txs } = load(dir);
  const progs = programsFromJson(manifest.programs);
  const run = async (p: LeanPrograms) => {
    const store = new LocalLeanStore(":memory:");
    store.setMeta("backfilled", "x");
    let foreign = 0;
    for (const t of txs) {
      const states = withState && t.accountStates ? stateReaderFromBase64(t.accountStates) : () => undefined;
      const r = await recordLeanTransaction(asTx(t), p, states, store.deps());
      foreign += r.decoded.foreignDex;
    }
    return { out: dump(store), foreign, counts: store.counts() };
  };
  it("same rows with and without dex scoping (every op in the capture is on the stack's dex)", async () => {
    const plain = await run(progs);
    const scopedRun = await run({ ...progs, dex: manifest.dex });
    expect(plain.counts.events + plain.counts.trades).toBeGreaterThan(5);
    expect(scopedRun.foreign).toBe(0);
    expect(scopedRun.out).toBe(plain.out);
  });
  it("with a different dex configured nothing of the dex-bound kinds is recorded", async () => {
    const r = await run({ ...progs, dex: FOREIGN });
    expect(r.foreign).toBeGreaterThan(0);
    const c = r.counts;
    expect(c.trades).toBe(0);
    expect(c.markets).toBe(0);
    const bound = ["dex_init", "market_created", "market_resolved", "portfolio_open", "collateral_deposit", "collateral_withdraw", "insurance_deposit", "insurance_withdraw", "buffer_deposit", "buffer_withdraw", "reward_claim", "fill", "liquidation", "dead_leg_cleared", "resolved_claim", "unresolved_fill", "rc_drain", "rc_split", "market_winddown", "matcher_bound", "account_close", "relay_crank"];
    const store = new LocalLeanStore(":memory:");
    store.setMeta("backfilled", "x");
    for (const t of txs) await recordLeanTransaction(asTx(t), { ...progs, dex: FOREIGN }, withState && t.accountStates ? stateReaderFromBase64(t.accountStates) : () => undefined, store.deps());
    const left = (store.db.prepare("SELECT DISTINCT kind FROM lean_events").all() as { kind: string }[]).map((x) => x.kind).filter((k) => bound.includes(k));
    expect(left).toEqual([]);
  });
});

describe("I-1 ingest counts a foreign-dex transaction once, not once per instruction", () => {
  it("report.foreignDexTxs is a count of transactions", async () => {
    const { manifest, txs } = load("m1-local");
    const progs = { ...programsFromJson(manifest.programs), dex: FOREIGN };
    const rpc: RpcCall = async (method, params) => {
      if (method === "getSignaturesForAddress") return [...txs].reverse().map((t) => ({ signature: t.signature, slot: t.slot, err: null }));
      if (method === "getTransaction") { const t = txs.find((x) => x.signature === params[0])!; return { ...t.tx, slot: t.slot, blockTime: t.blockTime }; }
      throw new Error("unexpected " + method);
    };
    const rep = await ingestLean({ rpc, programs: progs, sourceAddresses: [manifest.dex], limit: 1000, dry: true, headState: false });
    const per = txs.map((t) => decodeLeanTransaction(asTx(t), progs, () => undefined).foreignDex);
    expect(per.some((n) => n > 1)).toBe(true); // the capture has transactions with several foreign instructions
    expect(rep.foreignDexTxs).toBe(per.filter((n) => n > 0).length);
    expect(rep.foreignDexTxs).toBeLessThan(per.reduce((a, b) => a + b, 0));
    expect(rep.trades + rep.markets).toBe(0);
  });
});
