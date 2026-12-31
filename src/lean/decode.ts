/**
 * Lean decoder: turns ONE confirmed Percolator-Lean transaction into indexer rows.
 *
 * WHY THIS EXISTS. The Lean Core emits no events (percolator-lean ARCHITECTURE.md §2 "Core events"): a fill, a liquidation or a
 * deposit is visible only in (a) the instruction data, (b) the transaction's token-balance changes and (c) the account state
 * the transaction left behind. So every row below is derived from those three and from nothing else, and each field says which.
 *
 * THE EVIDENCE RULES (a row is written only when its evidence is complete; otherwise the instruction goes to `unresolved`):
 *  - FILLS (core op 23 TradeWithMatcher). The instruction carries only `maxQty` / `limitPrice` (requests). What was executed is
 *    in the matcher ctx the Core read after the CPI (TradeAndLiqOps.lean `settleMatcherOffersLoop`: `mcData + 16 + i*16` =
 *    (execPrice, fillQty), validated `0 < fill <= maxQty`, limit price enforced, header `seq` == the request's seq). The decoder
 *    reads those slots from the ctx's POST state and accepts them only when the ctx `seq` equals the `seq` in the matcher
 *    request that this same transaction's CPI carried (request @24): a ctx that a LATER instruction or transaction rewrote has
 *    another seq and is refused, never read as this fill.
 *  - FEES. Every trade fee is credited 100% to `Market.rewardAccrued` (Kernels.lean `creditTradeFee` :854-859), so the fee of a
 *    fill is the market's `rewardAccrued` POST - PRE, accepted only when exactly one fee-affecting instruction of the transaction
 *    names that market and both states are present.
 *  - LIQUIDATIONS (op 12). Size = the victim leg's rawBasis PRE - POST (the Core closes `rawClose`, which is bounded by `reqQty`
 *    and forced to the whole leg on bankruptcy), price = the market mark, fee = the liquidator token account's balance change.
 *  - DEPOSITS / WITHDRAWALS. Amount = instruction data, cross-checked against the vault token account's balance change when the
 *    transaction meta carries it (a mismatch is `unresolved`, never silently written).
 *  - MARKETS (op 2). Parameters = instruction data; marketId = the market account's POST state.
 *
 * Units written (same as the v2.2 rows the rest of the indexer produces): `trades.size` = base quantity in POS_SCALE (1e6)
 * units, `trades.price` = USD per token (E6 / 1e6, `price_lot_exp` 0), `trades.fee` = USD (6-decimal collateral atoms / 1e6).
 * `trades.side` is the direction of the ROW'S TRADER'S trade: 'long' = buys, 'short' = sells (for a liquidation row: the side
 * of the liquidated position).
 */
import {
  CORE_OP,
  OfferOff,
  ReqOff,
  SIDE,
  TRADE_MODE,
  pflLBuys,
  VAULT_OP,
  INS_OP,
  MAGIC,
  keyAt,
  readCtxQuotes,
  readPvReceipt,
  u32,
  u64,
  readersOf,
  POSITION_CHANGING_OPS,
  RW_CORE_OP,
  RW_INS_OP,
} from "./layout.js";
import { rewriteCoreHandlers } from "./decodeRewrite.js";
import { classifyRcFill, decodeCompanionLog64, UNKNOWN_EVENT, type CompanionModule, type SolLog64Event } from "./events.js";

const COMPANION_KIND = {
  vault: "vault_module_event",
  reward: "reward_module_event",
  insurance: "ins_module_event",
  riskController: "risk_controller_event",
  longTailVault: "long_tail_vault_event",
  launcher: "launcher_event",
  core: "launcher_event", // never used: Core lines are read apart (rewrite-v1), not through decodeCompanions
  feedRelay: "launcher_event", // replaced by the relay decoder (item: FeedRelay v3)
} as const;
import type { IndexerTradeRow } from "../db/insertTradeRow.js";
import type { LpVaultEvent } from "../lpVault/decoder.js";
import { RC_FAST_FILL, isSeatOf, seatsNamedIn } from "./seats.js";
import { PublicKey } from "@solana/web3.js";
import type { AccountSnap, LeanDecoded, LeanEventKind, LeanEventRow, LeanIx, LeanPrograms, LeanTx, PositionContext, SeatLookup, StateReader } from "./types.js";

const E6 = 1_000_000;
/** trades.leg_index of a liquidation row: the v2.2 marker convention (services/v22LogEvents.ts `liquidationMarkers`). */
const LIQ_LEG_BASE = 1000;
/** trades.leg_index of a wind-down close row (no fill ordinal exists: one row per ClearDeadLeg instruction), + the top-level instruction, + 1000 for each clear before it there */
export const WIND_DOWN_LEG_BASE = 100_000;
/** lean_events.inner_index of a `fill` event: one instruction (a k-leg TradeWithMatcher) holds k fills, so the fill ordinal is the key
 *  (same idea as v22FillEvents.LOG_EVENT_INNER_BASE: it cannot collide with a real inner-instruction position). */
export const FILL_INNER_BASE = 1_000_000;

const CORE_NAMES: Readonly<Record<number, string>> = Object.fromEntries(Object.entries(CORE_OP).map(([k, v]) => [v, k]));
const VAULT_NAMES: Readonly<Record<number, string>> = Object.fromEntries(Object.entries(VAULT_OP).map(([k, v]) => [v, k]));

/**
 * Core ops that cannot move a Market's `rewardAccrued` BY A TRADE FEE: a market named only by these has no fee question.
 * Verified against percolator-lean a653dcf (Percolator/Core): the trade fee is credited only by `creditTradeFee` (Kernels.lean
 * :858, called from tradeCore :1003 / :1109, i.e. ops 11 and 23); the only other writers of `rewardAccrued` are `sweepResolvedDust`
 * (:120, run by ResolveMarket 16 and ClaimResolved 17: a resolved market cannot trade, so no fill shares a market with them) and
 * ClaimReward 21 (subtracts; deliberately NOT neutral: it would corrupt a POST - PRE delta). Liquidate 12 pays the liquidator, not
 * the reward account. RC exits that bundle [Core ClearDeadLeg, RC Trade] (case 1) or [RC Split, RC Trade] (case 5) rely on this.
 */
const FEE_NEUTRAL_OPS: ReadonlySet<number> = new Set([
  CORE_OP.CreateMarket,
  CORE_OP.UpdateOracle,
  CORE_OP.InitPortfolio,
  CORE_OP.DepositCollateral,
  CORE_OP.WithdrawCollateral,
  CORE_OP.DepositInsurance,
  CORE_OP.WithdrawInsurance,
  CORE_OP.RefreshLeg,
  CORE_OP.Liquidate,
  CORE_OP.ClearDeadLeg,
  CORE_OP.StartWindDown,
  CORE_OP.ClaimResolved,
  CORE_OP.CloseAccount,
  CORE_OP.SetPortfolioMatcher,
  CORE_OP.DepositBuffer,
  CORE_OP.WithdrawBuffer,
]);

/** Core ops that move tokens through the DEX vault / a pool token account. */
const MONEY_MOVE_OPS: ReadonlySet<number> = new Set([
  CORE_OP.DepositCollateral, CORE_OP.WithdrawCollateral, CORE_OP.DepositInsurance, CORE_OP.WithdrawInsurance, CORE_OP.ClaimReward, CORE_OP.DepositBuffer, CORE_OP.WithdrawBuffer,
]);

/**
 * DEX SCOPE (audit I-1). The listing is by the Dex ACCOUNT, so a transaction on another Dex of the same Core program that names the stack's
 * Dex as an extra account is listed too; the program id alone proves nothing. Every Core op whose ABI carries a dex account has it FIRST
 * (percolator-lean Core: InitDexAccs, CreateMarketAccs, InitPortfolioAccs, ResolveMarketAccs, DexMarketPortfolioAccs, TradePrefixAccs,
 * LiquidateBaseAccs, TradeWithMatcherPrefixAccs, VaultTransferAccs, RewardTransferAccs): such an instruction is decoded only when
 * accounts[0] is the stack's Dex (`LeanPrograms.dex`).
 */
const CORE_DEX_ACCOUNT = 0;
const CORE_DEX_OPS: ReadonlySet<number> = new Set([
  CORE_OP.InitDex, CORE_OP.CreateMarket, CORE_OP.InitPortfolio, CORE_OP.DepositCollateral, CORE_OP.WithdrawCollateral, CORE_OP.DepositInsurance,
  CORE_OP.WithdrawInsurance, CORE_OP.RefreshLeg, CORE_OP.Trade, CORE_OP.Liquidate, CORE_OP.ClearDeadLeg, CORE_OP.ResolveMarket, CORE_OP.ClaimResolved,
  CORE_OP.ClaimReward, CORE_OP.TradeWithMatcher, CORE_OP.DepositBuffer, CORE_OP.WithdrawBuffer,
]);
/**
 * Core ops with NO dex account (UpdateOracleAccs [market, oracleAuth], StartWindDownAccs [market, ..], CloseAccountAccs [account, authority, dest],
 * SetPortfolioMatcherBaseAccs [portfolio, owner, ctx]): the value is the position of the account the op acts on. Such an instruction is decoded
 * only for an account the stack owns: the account's own state names the stack's Dex, or an in-scope instruction of the same transaction
 * (which Core checked against the dex) names it, or the recorded history knows it (`PositionContext.ownsAccount`). Else it is skipped.
 */
const CORE_ACCOUNT_OPS: Readonly<Record<number, number>> = { [CORE_OP.UpdateOracle]: 0, [CORE_OP.StartWindDown]: 0, [CORE_OP.CloseAccount]: 0, [CORE_OP.SetPortfolioMatcher]: 0 };
const INS_OPS: ReadonlySet<number> = new Set(Object.values(INS_OP));
/** the dex account position of InitPool / Deposit */
/** the account counts of those two ABIs (7 / 10): a shorter instruction is not that layout and is not judged */
const insShaped = (ix: LeanIx): boolean => ix.accounts.length >= (ix.data[0] === INS_OP.InitPool ? 7 : 10);
const INS_DEX_ACCOUNT = 3;
/** RiskController Drain / Split: [cfg, percolator, dex, ...] */
const RC_DEX_ACCOUNT = 2;
/** PercolatorVault InitVault: [vault, authority, dex, vaultPortfolio] */
const VAULT_DEX_ACCOUNT = 2;
/** the accounts a dex-bound Core instruction makes Core validate against the dex (market / portfolios): same-transaction evidence for the ops without a dex account */
function coreBoundAccounts(op: number, d: Uint8Array, a: readonly string[], rw: boolean): string[] {
  if (rw) return rwBoundAccounts(op, a);
  switch (op) {
    case CORE_OP.Trade: return [a[1], a[2], a[4]];
    // a[7] (liqPfl) is checked against the dex only in mode 1 (d[1] === 1); in mode 0 it is a trailing freshness witness Core does not bind
    case CORE_OP.Liquidate: return d[1] === 1 ? [a[1], a[2], a[7]] : [a[1], a[2]];
    case CORE_OP.TradeWithMatcher: return [a[1], a[3], ...a.slice(6, 6 + Math.min(d[1] ?? 0, 8))];
    case CORE_OP.RefreshLeg: case CORE_OP.ClearDeadLeg: case CORE_OP.ClaimResolved: return [a[1], a[2]];
    case CORE_OP.CreateMarket: case CORE_OP.InitPortfolio: case CORE_OP.DepositCollateral: case CORE_OP.WithdrawCollateral: case CORE_OP.DepositInsurance:
    case CORE_OP.WithdrawInsurance: case CORE_OP.DepositBuffer: case CORE_OP.WithdrawBuffer: case CORE_OP.ClaimReward: case CORE_OP.ResolveMarket: return [a[1]];
    default: return [];
  }
}

// ---- rewrite-v1: which Core ops carry the dex, and which act on an account that must be proven the stack's ----
const RW_OP = RW_CORE_OP;
const RW_CORE_DEX_OPS: ReadonlySet<number> = new Set([
  RW_OP.InitDex, RW_OP.CreateMarket, RW_OP.InitPortfolio, RW_OP.DepositCollateral, RW_OP.WithdrawCollateral, RW_OP.DepositInsurance, RW_OP.WithdrawInsurance,
  RW_OP.RefreshLeg, RW_OP.Trade, RW_OP.Liquidate, RW_OP.Takeover, RW_OP.ClaimReward, RW_OP.TradeWithMatcher, RW_OP.DepositBuffer, RW_OP.WithdrawBuffer,
]);
const RW_CORE_ACCOUNT_OPS: Readonly<Record<number, number>> = {
  [RW_OP.UpdateOracle]: 0, [RW_OP.ClearDeadLeg]: 0, [RW_OP.StartWindDown]: 0, [RW_OP.ResolveMarket]: 0, [RW_OP.ClaimResolved]: 0, [RW_OP.CloseAccount]: 0,
  [RW_OP.SetPortfolioMatcher]: 0, [RW_OP.CloseMarket]: 0,
};
function rwBoundAccounts(op: number, a: readonly string[]): string[] {
  switch (op) {
    case RW_OP.Trade: return [a[1], a[2], ...a.slice(5)];
    case RW_OP.TradeWithMatcher: return [a[1], a[3], ...a.slice(7)];
    case RW_OP.RefreshLeg: case RW_OP.Liquidate: return a.slice(1);
    case RW_OP.Takeover: return [a[1], a[2], ...a.slice(4)];
    case RW_OP.WithdrawCollateral: return [a[1], ...a.slice(7)];
    case RW_OP.CreateMarket: case RW_OP.InitPortfolio: case RW_OP.DepositCollateral: case RW_OP.DepositInsurance: case RW_OP.WithdrawInsurance:
    case RW_OP.DepositBuffer: case RW_OP.WithdrawBuffer: case RW_OP.ClaimReward: return [a[1]];
    default: return [];
  }
}

export interface Loc {
  ixIndex: number;
  /** -1 = top level */
  innerIndex: number;
  ix: LeanIx;
  /** instructions executed after this one in the same inner group (where its CPIs are); a top-level ix's own CPIs for a top-level ix */
  after: readonly LeanIx[];
  /** the instruction that CPI'd into this one (null for a top-level ix, or when the CPI stack cannot be reconstructed) */
  parent: LeanIx | null;
  /** position in the transaction's pre-order instruction list = the n-th `invoke [d]` line of the logs */
  seq: number;
  /** position among the instructions that LOG an `invoke` line (a signature precompile logs none, so it has -1 and shifts nothing): the index into `byFrame` */
  fseq: number;
}

/** RiskController v8 instruction numbers (RiskController.lean header; client/risk.ts). rewrite-v1: only Trade and SyncRec are these; 13 is SeatWithdraw and 14 FastFill (seats.ts). */
const RC_OP = { Trade: 1, SyncRec: 6, Split: 13, Drain: 14 } as const;
/** Launcher v10 instruction numbers (Launcher.lean header; client/launcher.ts). */
const LAUNCHER_OP = { LaunchMarket: 1, Distribute: 2, Activate: 3, BindVault: 4, RegisterFeed: 5, RetireFeed: 6, Unverify: 7, RefreshFeed: 8, UnverifyMark: 9 } as const;
/** RC Op 1 Trade accounts: [cfg, percolator, dex, market, lp, rxL, rxS, rcPda, takerPfl, takerOwner(S), takerRec, sys, ...markets] */
const RC_TRADE = { rcPda: 7, takerPfl: 8, takerOwner: 9, minAccounts: 12 } as const;
/** RC Op 13 Split accounts: [cfg, percolator, dex, market, lp, rxL, rxS, rcPda, holderPfl, holderOwner(S), holderRec, (holderTok, mint, vault, tokProg)?] */
const RC_SPLIT = { rcPda: 7, holderPfl: 8, holderOwner: 9, minAccounts: 11 } as const;

const iso = (t: number | null): string | null => (t == null ? null : new Date(t * 1000).toISOString());
const usd = (atoms: bigint): number => Number(atoms) / E6;
const asNumber = (v: bigint): number | null => (v <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(v) : null);

export function decodeLeanTransaction(tx: LeanTx, programs: LeanPrograms, states: StateReader, ctx?: PositionContext, walletOfSeat?: SeatLookup): LeanDecoded {
  const out: LeanDecoded = { signature: tx.signature, trades: [], markets: [], marketStatus: [], events: [], lpVaultEvents: [], seats: [], unresolved: [], ignored: [], foreignDex: 0, ownerUnknown: [] };
  if (tx.failed) return out;
  const blockTime = iso(tx.blockTime);
  const rw = programs.coreRules === "rewrite-v1";
  const { readMarket, readPortfolio } = readersOf(programs.coreRules);
  const coreDexOps = rw ? RW_CORE_DEX_OPS : CORE_DEX_OPS;
  const coreAccountOps = rw ? RW_CORE_ACCOUNT_OPS : CORE_ACCOUNT_OPS;
  const insOps: ReadonlySet<number> = rw ? new Set(Object.values(RW_INS_OP)) : INS_OPS;
  const insDexOps: ReadonlySet<number> = new Set<number>(rw ? [RW_INS_OP.InitPool, RW_INS_OP.Deposit, RW_INS_OP.InitBufferPool] : [INS_OP.InitPool, INS_OP.Deposit]);
  const insShapedRw = (ix: LeanIx): boolean => (rw && ix.data[0] === RW_INS_OP.InitBufferPool ? ix.accounts.length >= 7 : insShaped(ix));

  // ---- flatten (top-level, then its CPIs) ----
  const locs: Loc[] = [];
  tx.instructions.forEach((top, i) => {
    locs.push({ ixIndex: i, innerIndex: -1, ix: top, after: top.inner, parent: null, seq: locs.length, fseq: 0 });
    top.inner.forEach((ix, j) => {
      // parent = the closest earlier instruction of the group one level up (stackHeight 2 = a CPI of the top-level ix); without
      // stack heights the only safe statement is "somewhere under the top-level ix", so the top-level ix is returned
      let parent: LeanIx = top;
      if (ix.stackHeight != null && ix.stackHeight > 2) {
        for (let k = j - 1; k >= 0; k--) {
          if (top.inner[k].stackHeight === ix.stackHeight - 1) {
            parent = top.inner[k];
            break;
          }
        }
      }
      locs.push({ ixIndex: i, innerIndex: j, ix, after: top.inner.slice(j + 1), parent, seq: locs.length, fseq: 0 });
    });
  });
  // the precompiles (signature checks) print no invoke line: the n-th invoke line of the log belongs to the n-th OTHER instruction (audit #577)
  const PRECOMPILES = new Set(["Ed25519SigVerify111111111111111111111111111", "KeccakSecp256k11111111111111111111111111111", "Secp256r1SigVerify1111111111111111111111111"]);
  let nextFrame = 0;
  for (const x of locs) x.fseq = PRECOMPILES.has(x.ix.programId) ? -1 : nextFrame++;
  const byFrame = locs.filter((x) => x.fseq >= 0);
  /** the log is whole and lines up with the instruction list: the ABSENCE of an expected line then means something (a truncated log, or one that does not line up, proves nothing) */
  const logsReliable = Array.isArray(tx.logs) && !tx.logs.some((x) => typeof x === "string" && x.startsWith("Log truncated")) && tx.logs.filter((x) => typeof x === "string" && /^Program \S+ invoke \[\d+\]$/.test(x)).length === byFrame.length;
  // the companion modules' log events, attributed to the instruction frame that emitted them (see events.ts `invokeSeq`)
  const companionModules = new Map<string, CompanionModule>();
  for (const [mod, ids] of [["vault", programs.vault], ["reward", programs.reward], ["insurance", programs.insurance], ["riskController", programs.riskController], ["longTailVault", programs.longTailVault], ["launcher", programs.launcher], ["feedRelay", programs.feedRelay]] as const)
    for (const id of ids ?? []) companionModules.set(id, mod);
  const logEvents = decodeCompanionLog64(tx.logs, companionModules, programs.coreRules);
  const coreLog = rw ? decodeCompanionLog64(tx.logs, new Map([...programs.core].map((id) => [id, "core" as const]))) : [];
  /** the words of the Core's own log line of exactly this instruction (rewrite-v1), or null */
  const coreWords = (l: Loc): bigint[] | null => {
    const e = coreLog.find((x) => x.invokeSeq === l.fseq && x.program === l.ix.programId && x.tag === l.ix.data[0]);
    return e ? [e.fields.arg1, e.fields.arg2, e.fields.arg3, e.fields.arg4] : null;
  };
  /** log events of exactly this instruction's frame; [] when the log's invoke sequence does not line up with the instruction list */
  const frameEvents = (l: Loc): SolLog64Event[] => logEvents.filter((e) => e.invokeSeq === l.fseq && byFrame[e.invokeSeq]?.ix.programId === e.program);
  const isRc = (ix: LeanIx | null | undefined): boolean => !!ix && !!programs.riskController?.has(ix.programId) && ix.data.length >= 1;
  /** the RC instructions that carry the dex at RC_DEX_ACCOUNT and check it */
  const rcDexOps: ReadonlySet<number> = new Set<number>(rw ? [RC_OP.Trade, RC_FAST_FILL.op, 16, 22, 23] : [RC_OP.Trade, RC_OP.Split, RC_OP.Drain]);
  if (rw) out.seats = seatsNamedIn(locs.map((l) => l.ix), isRc);
  /** who a portfolio's owner stands for. A seat (a program address) has its wallet on record; if it has none, the caller is asked to read the account, and until then (or if it is no seat) the owner stands. */
  const holderOf = (l: Loc, owner: string): string => {
    if (!rw) return owner;
    const known = out.seats.find((x) => x.seat === owner)?.wallet ?? walletOfSeat?.(owner);
    if (known) { if (!out.seats.some((x) => x.seat === owner)) out.seats.push({ seat: owner, wallet: known }); return known; } // kept, and earlier rows under the seat go under the wallet
    const rcProgram = programs.riskController?.values().next().value;
    if (rcProgram && !PublicKey.isOnCurve(new PublicKey(owner).toBytes())) unresolved(l, "Seat", `the owner ${owner} is a program address with no wallet on record: the row names the owner`, true, { seat: { address: owner, rcProgram } });
    return owner;
  };
  /** the wallet of a seat: who signed the order, who another instruction of this transaction names, or who is on record; whichever it is, the seat's address must derive from it */
  const seatWallet = (seat: string, rcProgram: string, rcCfg: string, signer: string): string | null => {
    const here = out.seats.find((x) => x.seat === seat);
    if (here) return here.wallet;
    const wallet = [signer, walletOfSeat?.(seat)].find((w) => !!w && isSeatOf(seat, rcProgram, rcCfg, w));
    if (!wallet) return null;
    out.seats.push({ seat, wallet });
    return wallet;
  };

  // ---- dex scope (audit I-1): which Core instructions belong to the stack's Dex ----
  const dexKey = programs.dex ?? null;
  const outOfScope = new Set<LeanIx>(); // instructions of another Dex (counted once each in out.foreignDex, decoded never)
  let foreignOnlyTx = false; // N3: every dex-scoped instruction of the transaction is another Dex's: the companion log events (insurance / RC / launcher / reward / relay) are not the stack's
  const ownedHere = new Set<string>(); // accounts that an in-scope instruction of THIS transaction made Core check against the stack's dex
  if (dexKey) {
    const coreLocs = locs.filter((l) => programs.core.has(l.ix.programId) && l.ix.data.length >= 1);
    for (const l of coreLocs) {
      const op = l.ix.data[0];
      if (!coreDexOps.has(op)) continue;
      if (l.ix.accounts[CORE_DEX_ACCOUNT] !== dexKey) { outOfScope.add(l.ix); continue; }
      for (const k of coreBoundAccounts(op, l.ix.data, l.ix.accounts, rw)) if (k) ownedHere.add(k);
      // a market a Launcher LaunchMarket made: its MarketRecord (account 1) is the stack's too (Activate / Unverify name only the record or the market)
      if (op === CORE_OP.CreateMarket && l.parent && programs.launcher?.has(l.parent.programId) && l.parent.data[0] === LAUNCHER_OP.LaunchMarket && l.parent.accounts[1]) ownedHere.add(l.parent.accounts[1]);
    }
    const stateDex = (k: string): string | null => {
      const s = states(k);
      for (const b of [s?.pre, s?.post]) { const dx = readMarket(b)?.dex ?? readPortfolio(b)?.dex; if (dx) return dx; }
      return null;
    };
    /** does the stack own this account? the account's own state is conclusive when it can be read ("foreign"); else evidence ("ours") or "unknown" */
    const ownership = (k: string | undefined): "ours" | "foreign" | "unknown" => {
      if (!k) return "unknown";
      const sd = stateDex(k);
      if (sd !== null) return sd === dexKey ? "ours" : "foreign";
      return ownedHere.has(k) || ctx?.ownsAccount?.(k) === true ? "ours" : "unknown";
    };
    /** drop an instruction whose account is not proven ours; "unknown" is recorded apart from "foreign" (out.ownerUnknown) */
    const dropUnlessOurs = (l: Loc, account: string | undefined, program: string, op: number, alsoOurs = false): void => {
      if (alsoOurs) return;
      const o = ownership(account);
      if (o === "ours") return;
      outOfScope.add(l.ix);
      if (o === "unknown") out.ownerUnknown.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program, op, account: account ?? null });
    };
    for (const l of coreLocs) {
      const pos = coreAccountOps[l.ix.data[0]];
      if (pos !== undefined) dropUnlessOurs(l, l.ix.accounts[pos], "core", l.ix.data[0]);
    }
    for (const l of locs) {
      if (!isRc(l.ix) || !rcDexOps.has(l.ix.data[0])) continue;
      if (l.ix.accounts[RC_DEX_ACCOUNT] !== dexKey) outOfScope.add(l.ix);
    }
    // Insurance module InitPool (op 0) / Deposit (op 1) carry the dex at account 3 and check it against the pool and market (InsuranceModule.lean handleInitPool / handleDepositK)
    const dexChecked = new Set<LeanIx>(); // instructions put out of scope because they name ANOTHER dex (proven foreign, as against owner-unknown)
    for (const l of locs) {
      if (!programs.insurance?.has(l.ix.programId) || l.ix.data.length < 1 || !insDexOps.has(l.ix.data[0]) || !insShapedRw(l.ix)) continue;
      if (l.ix.accounts[INS_DEX_ACCOUNT] !== dexKey) { outOfScope.add(l.ix); dexChecked.add(l.ix); }
    }
    for (const l of locs) {
      if (!programs.vault?.has(l.ix.programId) || l.ix.data.length < 1) continue;
      // InitVault names the dex; the other vault ops name only the vault registry, which is the stack's once its InitVault was recorded
      if (l.ix.data[0] === VAULT_OP.InitVault) { if (l.ix.accounts[VAULT_DEX_ACCOUNT] !== dexKey) outOfScope.add(l.ix); else if (l.ix.accounts[0]) ownedHere.add(l.ix.accounts[0]); }
    }
    for (const l of locs) {
      if (!programs.vault?.has(l.ix.programId) || l.ix.data.length < 1 || l.ix.data[0] === VAULT_OP.InitVault) continue;
      // evidence: the vault op's own Core CPI on the stack's dex (Core checked the dex at its accounts[0]); the vault's state names no dex
      // exactly one level below the vault op (stack heights); without them the depth is unknown and an attacker proxy could sit between: not ours
      const vh = l.innerIndex < 0 ? 1 : l.ix.stackHeight;
      const ownCpi = vh != null && locs.some((x) => x.parent === l.ix && x.ix.stackHeight != null && x.ix.stackHeight === vh + 1 && programs.core.has(x.ix.programId) && x.ix.data.length >= 1 && coreDexOps.has(x.ix.data[0]) && x.ix.accounts[CORE_DEX_ACCOUNT] === dexKey);
      dropUnlessOurs(l, l.ix.accounts[0], "vault", l.ix.data[0], ownCpi);
    }
    for (const l of locs) {
      if (!programs.launcher?.has(l.ix.programId) || l.ix.data.length < 1) continue;
      const op = l.ix.data[0], a = l.ix.accounts;
      if (op !== LAUNCHER_OP.Activate && op !== LAUNCHER_OP.Unverify && op !== LAUNCHER_OP.UnverifyMark) continue;
      // the listing decisions name the market (Activate / UnverifyMark: account 2) or only the record (Unverify: account 1); the Launcher's own instance of another Dex owns neither
      dropUnlessOurs(l, op === LAUNCHER_OP.Unverify ? a[1] : a[2], "launcher", op);
    }
    out.foreignDex = outOfScope.size;
    // proof that an instruction is the stack's (not merely "not dropped"): an in-scope Core instruction, an insurance InitPool / Deposit, an RC Trade / Split / Drain,
    // or a vault / launcher op that was not put out of scope (their dex / ownership checks above), or any RC / launcher instruction with an in-scope Core CPI child
    const isCoreScoped = (l: Loc): boolean => programs.core.has(l.ix.programId) && l.ix.data.length >= 1 && (coreDexOps.has(l.ix.data[0]) || coreAccountOps[l.ix.data[0]] !== undefined);
    const oursIx = (l: Loc): boolean => {
      if (outOfScope.has(l.ix)) return false;
      if (isCoreScoped(l)) return true;
      const o = l.ix.data[0];
      if (programs.insurance?.has(l.ix.programId) && l.ix.data.length >= 1) return insDexOps.has(o) && insShapedRw(l.ix); // dex@3 was checked above
      if (isRc(l.ix)) { if (rcDexOps.has(o)) return true; } // dex@2 was checked above
      else if (programs.vault?.has(l.ix.programId) && l.ix.data.length >= 1) return true; // survived the ownership drop
      else if (programs.launcher?.has(l.ix.programId) && l.ix.data.length >= 1) { if (o === LAUNCHER_OP.Activate || o === LAUNCHER_OP.Unverify || o === LAUNCHER_OP.UnverifyMark) return true; }
      else return false;
      return locs.some((x) => x.parent === l.ix && isCoreScoped(x) && !outOfScope.has(x.ix));
    };
    // N3: companion log events (insurance / RC / launcher / reward / relay) are recorded only when something in the transaction is proven the stack's.
    // Nothing is, and some dex-scoped instruction was dropped (it names another dex, or its owner is unknown): the events are not recorded either.
    foreignOnlyTx = outOfScope.size > 0 && !locs.some(oursIx);
  }
  const isCore = (l: Loc) => programs.core.has(l.ix.programId) && l.ix.data.length >= 1 && !outOfScope.has(l.ix);

  // How many fee-affecting core instructions name each market (fee attribution is exact only for exactly one).
  const marketTouches = new Map<string, number>();
  for (const l of locs) {
    if (!isCore(l) || (!rw && FEE_NEUTRAL_OPS.has(l.ix.data[0]))) continue;
    const named = rw ? rwFeeMarkets(l.ix) : l.ix.accounts;
    for (const k of new Set(named)) marketTouches.set(k, (marketTouches.get(k) ?? 0) + 1);
  }

  // ---- helpers ----
  const unresolved = (l: Loc, op: string, reason: string, rowWritten = false, extra: Pick<LeanDecoded["unresolved"][number], "scope" | "matcher" | "seat" | "unknown" | "proven"> = {}) =>
    out.unresolved.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, op, reason, rowWritten, ...extra });
  const event = (l: Loc, kind: LeanEventKind, e: Partial<Pick<LeanEventRow, "slab_address" | "actor" | "subject" | "amount" | "detail">>, innerIndex = l.innerIndex) =>
    out.events.push({
      signature: tx.signature,
      ix_index: l.ixIndex,
      inner_index: innerIndex,
      kind,
      slab_address: e.slab_address ?? null,
      actor: e.actor ?? null,
      subject: e.subject ?? null,
      amount: e.amount ?? null,
      // an instruction reached by CPI (e.g. the vault's own core DepositCollateral) is flagged so a "user deposits" sum can exclude it
      detail: l.innerIndex >= 0 ? { ...(e.detail ?? {}), via_cpi: true, parent_program: tx.instructions[l.ixIndex]?.programId ?? null } : e.detail ?? {},
      slot: tx.slot,
      block_time: blockTime,
    });
  const snap = (key: string | undefined): AccountSnap => (key ? states(key) ?? {} : {});
  /** The instruction is long/wide enough to be decoded (else `unresolved`: a truncated or foreign layout is never guessed at). */
  const shape = (l: Loc, name: string, minData: number, minAccounts: number): boolean => {
    if (l.ix.data.length >= minData && l.ix.accounts.length >= minAccounts) return true;
    unresolved(l, name, `unexpected shape: ${l.ix.data.length} data bytes / ${l.ix.accounts.length} accounts (need >= ${minData} / ${minAccounts})`);
    return false;
  };
  /** Market fee credited by this transaction (rewardAccrued POST - PRE), only when attributable to a single instruction. A Core Trade
   *  that an RC Split / Drain made on this market (internal LP / receiver move) also credits a fee: it is recomputed from its own
   *  data (Core computeMarginReq on the market mark) and taken out, so [RC Split, RC Trade] (exit case 5) still resolves. */
  const feeOf = (market: string): { atoms: bigint | null; why: string | null } => {
    const m = snap(market);
    const pre = readMarket(m.pre);
    const post = readMarket(m.post);
    if (!pre || !post) return { atoms: null, why: "market state before/after not available" };
    const internal = locs.filter(
      (x) => !rw && isCore(x) && x.ix.data[0] === CORE_OP.Trade && x.ix.accounts[1] === market && x.parent !== null && isRc(x.parent) && (x.parent.data[0] === RC_OP.Split || x.parent.data[0] === RC_OP.Drain),
    );
    const n = (marketTouches.get(market) ?? 0) - internal.length;
    if (n !== 1) return { atoms: null, why: `${n} fee-affecting instructions name this market` };
    let internalFee = 0n;
    for (const x of internal) {
      const mode = x.ix.data[1];
      const qty = x.ix.data.length >= 10 ? u64(x.ix.data, 2) : 0n;
      // Kernels.lean tradeCore: hand-off (2/3) charges the buyer once, open (0) both parties, close (1) nobody; netted (4) is a mix
      const parties = mode === TRADE_MODE.HANDOFF_LONG || mode === TRADE_MODE.HANDOFF_SHORT ? 1n : mode === TRADE_MODE.OPEN ? 2n : mode === TRADE_MODE.CLOSE ? 0n : -1n;
      if (parties < 0n) return { atoms: null, why: "an internal RC move of Core mode 4 also credits a fee that cannot be separated" };
      const f = (((qty * pre.markPrice + BigInt(E6) - 1n) / BigInt(E6)) * pre.tradeFeeBps + 9_999n) / 10_000n;
      internalFee += parties * f;
    }
    if (post.rewardAccrued < pre.rewardAccrued) return { atoms: null, why: "rewardAccrued decreased" };
    const delta = post.rewardAccrued - pre.rewardAccrued;
    if (delta < internalFee) return { atoms: null, why: "rewardAccrued rose by less than the internal RC move's own fee" };
    return { atoms: delta - internalFee, why: null };
  };
  /** Token-balance change of `account` (post - pre) from the transaction meta, or null when the meta does not list it. */
  const tokenChange = (account: string | undefined): bigint | null => {
    const t = account ? tx.tokenDeltas.get(account) : undefined;
    return t ? t.post - t.pre : null;
  };
  /** Instructions this one called (its CPI subtree), in execution order. */
  const descendants = (l: Loc): readonly LeanIx[] => {
    if (l.innerIndex < 0) return l.after;
    const h = l.ix.stackHeight;
    if (h == null) return l.after;
    const out: LeanIx[] = [];
    for (const x of l.after) {
      if (x.stackHeight != null && x.stackHeight <= h) break;
      out.push(x);
    }
    return out;
  };
  /** `x` is `l` or one of the instructions `l` called */
  const within = (x: Loc, l: Loc): boolean => x === l || (x.ixIndex === l.ixIndex && descendants(l).includes(x.ix));
  /** Any instruction of this transaction OUTSIDE `l` that names `account`: a balance change or a position change of that account is then not `l`'s alone (audit #576). */
  const namedOutside = (l: Loc, account: string | undefined): boolean => !!account && locs.some((x) => !within(x, l) && x.ix.accounts.includes(account));
  /** The SPL token transfer `l` itself made (source -> destination), read from its own CPI subtree: the amount of THIS call, not a
   *  transaction-wide balance change (several Core calls through one staging token account net to 0, e.g. Launcher `distribute`).
   *  `tokenProgram` = the Core instruction's own token-program account. null = no such CPI in the transaction's meta. */
  const childTransfer = (l: Loc, source: string, destination: string, tokenProgram: string | undefined): bigint | null => {
    for (const x of descendants(l)) {
      if (tokenProgram && x.programId !== tokenProgram) continue;
      let src: string | undefined, dst: string | undefined, amt: bigint | null = null;
      if (x.parsed) {
        const info = x.parsed.info as { source?: string; destination?: string; amount?: string; tokenAmount?: { amount?: string } };
        if (x.parsed.type !== "transfer" && x.parsed.type !== "transferChecked") continue;
        src = info.source;
        dst = info.destination;
        const raw = info.amount ?? info.tokenAmount?.amount;
        amt = typeof raw === "string" && /^\d+$/.test(raw) ? BigInt(raw) : null;
      } else if (x.data.length >= 9 && x.data[0] === 3 && x.accounts.length >= 3) {
        [src, dst] = x.accounts; // Transfer [source, destination, authority] data [3, amount u64]
        amt = u64(x.data, 1);
      } else if (x.data.length >= 10 && x.data[0] === 12 && x.accounts.length >= 4) {
        src = x.accounts[0]; // TransferChecked [source, mint, destination, authority] data [12, amount u64, decimals]
        dst = x.accounts[2];
        amt = u64(x.data, 1);
      } else continue;
      if (src === source && dst === destination && amt !== null) return amt;
    }
    return null;
  };
  /** How many Core money-moving instructions name this token account (a tx-wide balance change is attributable only when 1). */
  const moveTouches = (account: string): number =>
    locs.filter((x) => isCore(x) && MONEY_MOVE_OPS.has(x.ix.data[0]) && x.ix.accounts.includes(account)).length;
  /** The amount `l` moved through `vault`, cross-checked: 'child' = its own SPL transfer CPI, 'delta' = the tx-wide balance change
   *  (only when no other Core move in the transaction names that account), 'none' = no evidence either way. */
  const movedAmount = (l: Loc, deposit: boolean, userTok: string, vault: string, tokenProgram: string | undefined): { amount: bigint | null; by: "child" | "delta" | "none" } => {
    const child = deposit ? childTransfer(l, userTok, vault, tokenProgram) : childTransfer(l, vault, userTok, tokenProgram);
    const dlt = tokenChange(vault);
    const sole = dlt !== null && moveTouches(vault) === 1; // the tx-wide change is this call's alone
    // when both sources exist they must agree: on disagreement the balance change is returned so the caller refuses the row
    if (child !== null && sole && (deposit ? dlt : -dlt) !== child) return { amount: deposit ? dlt : -dlt, by: "delta" };
    if (child !== null) return { amount: child, by: "child" };
    if (sole) return { amount: deposit ? dlt : -dlt, by: "delta" };
    return { amount: null, by: "none" };
  };
  let fillOrdinal = 0;
  let liqOrdinal = 0;

  // =====================================================================================================================
  // op 23 TradeWithMatcher: accounts [dex, takerPfl, taker(S), lpPfl, matcherProg, matcherCtx, market_0..k-1, ...]; data
  // [23, k, (mode, takerIsLong, maxQty u64, limitPrice u64) x k] (TradeAndLiqOps.lean handleTradeWithMatcher :648-660, percolator-cli
  // instructions.ts tradeWithMatcher :409-441).
  // =====================================================================================================================
  function decodeTradeWithMatcher(l: Loc): void {
    const d = l.ix.data;
    const a = l.ix.accounts;
    const name = "TradeWithMatcher";
    if (!shape(l, name, 2, 7)) return;
    const k = d[1];
    if (k < 1 || k > 8 || d.length < 2 + 18 * k || a.length < 6 + k) return void unresolved(l, name, `bad leg count ${k} for ${d.length} data bytes / ${a.length} accounts`);
    const [dex, takerPfl, taker, lpPfl, matcherProg, matcherCtx] = a;
    // The CPI request the Core sent to the matcher (same top-level instruction, after this one): [2, k, .., seq@24, offers@32].
    const req = l.after.find(
      (x) => x.programId === matcherProg && x.data.length >= ReqOff.offersBase + 48 * k && x.data[ReqOff.tag] === 2 && x.data[ReqOff.k] === k,
    );
    if (!req) return void unresolved(l, name, "matcher CPI request not found in the transaction's inner instructions");
    const reqSeq = u64(req.data, ReqOff.seq);
    const ctx = snap(matcherCtx);
    const quotes = readCtxQuotes(ctx.post, k);
    if (!quotes) return void unresolved(l, name, "matcher ctx POST state missing or not a valid MRET ctx");
    if (quotes.seq !== reqSeq) {
      return void unresolved(l, name, `matcher ctx seq ${quotes.seq} != this CPI's request seq ${reqSeq} (ctx was rewritten after this instruction; quote not attributable)`);
    }
    const preQuotes = readCtxQuotes(ctx.pre, 0);
    if (preQuotes && preQuotes.seq + 1n !== reqSeq) {
      return void unresolved(l, name, `matcher ctx PRE seq ${preQuotes.seq} + 1 != request seq ${reqSeq}`);
    }
    const takerPre = readPortfolio(snap(takerPfl).pre);
    for (let i = 0; i < k; i++) {
      const o = 2 + 18 * i;
      const mode = d[o];
      const takerIsLong = d[o + 1] !== 0;
      const maxQty = u64(d, o + 2);
      const limitPrice = u64(d, o + 10);
      const market = a[6 + i];
      const q = quotes.quotes[i];
      // Core (validateMatcherLeg): 0 < execPrice <= MAX_PRICE, 0 < fillQty <= maxQty, else the whole transaction fails.
      if (q.execPrice <= 0n || q.fillQty <= 0n || q.fillQty > maxQty) {
        unresolved(l, name, `leg ${i}: ctx quote (${q.execPrice}, ${q.fillQty}) violates the Core's own validation (maxQty ${maxQty})`);
        continue;
      }
      // takerIsBuying (TradeAndLiqOps.lean settleMatcherOffersLoop): (mode != CLOSE && takerIsLong) || (mode == CLOSE && !takerIsLong)
      const takerIsBuying = (mode !== TRADE_MODE.CLOSE && takerIsLong) || (mode === TRADE_MODE.CLOSE && !takerIsLong);
      const fee = feeOf(market);
      const mark = u64(req.data, ReqOff.offersBase + 48 * i + OfferOff.markPrice);
      const price = Number(q.execPrice) / E6;
      const row: IndexerTradeRow = {
        slab_address: market,
        trader: taker,
        side: takerIsBuying ? "long" : "short",
        size: q.fillQty.toString(),
        price,
        fee: fee.atoms === null ? 0 : usd(fee.atoms),
        tx_signature: tx.signature,
        asset_index: 0,
        leg_index: fillOrdinal,
        is_liquidation: false,
        // (execPrice, fillQty) are what the matcher returned AND the Core validated and settled: exact, not a request bound.
        size_provenance: "matcher_exact",
        created_at: blockTime ?? undefined,
      };
      out.trades.push(row);
      if (fee.atoms === null) unresolved(l, name, `leg ${i}: fee not attributed (${fee.why}); trades.fee written as 0`, true);
      event(l, "fill", {
        slab_address: market,
        actor: taker,
        subject: takerPfl,
        amount: q.fillQty.toString(),
        detail: {
          leg: i,
          fill_ordinal: fillOrdinal,
          op: "TradeWithMatcher",
          mode,
          taker_is_long_flag: takerIsLong,
          taker_is_buying: takerIsBuying,
          exec_price_e6: q.execPrice.toString(),
          fill_qty: q.fillQty.toString(),
          requested_qty: maxQty.toString(),
          limit_price_e6: limitPrice.toString(),
          mark_price_e6: mark.toString(),
          fee_atoms: fee.atoms === null ? null : fee.atoms.toString(),
          matcher_seq: reqSeq.toString(),
          dex,
          taker_portfolio: takerPfl,
          lp_portfolio: lpPfl,
          matcher_program: matcherProg,
          matcher_ctx: matcherCtx,
          taker_legs_before: takerPre ? takerPre.legs.map((x) => ({ market: x.market, side: x.side, raw: x.rawBasis.toString() })) : null,
        },
      }, FILL_INNER_BASE + fillOrdinal);
      fillOrdinal++;
    }
  }

  // =====================================================================================================================
  // op 11 Trade (bilateral, both owners sign): accounts [dex, market, pflL, ownerL(S), pflS, ownerS(S)]; data
  // [11, mode, qty u64 @2, execPrice u64 @10] (execPrice 0 = at mark). Modes (TradeAndLiqOps.lean handleTrade, Kernels.lean
  // tradeCore / tradeNettedCore): 0 open (pflL buys), 1 close (pflL sells), 2 long hand-off (pflL sells to pflS), 3 short hand-off
  // (pflL buys), 4 netted (pflL buys). One row per fill; trader = pflL's owner, EXCEPT when the Core was reached by CPI from a
  // RiskController v8 Op 1 Trade: there pflL/pflS owner is the RC's PDA on the LP side, so the row's trader is the RC taker.
  // =====================================================================================================================
  function decodeBilateralTrade(l: Loc): void {
    const d = l.ix.data;
    const a = l.ix.accounts;
    const name = "Trade";
    if (!shape(l, name, 10, 6)) return;
    const mode = d[1];
    if (mode > TRADE_MODE.NETTED) return void unresolved(l, name, `bilateral mode ${mode} is not a Core trade mode (0-4)`);
    const qty = u64(d, 2);
    const execPrice = d.length >= 18 ? u64(d, 10) : 0n;
    const [dex, market, longPfl, longOwner, shortPfl, shortOwner] = a;
    const parent = l.parent;
    const rcParent: LeanIx | null = parent !== null && isRc(parent) ? parent : null;
    const viaRc = rcParent !== null;
    if (parent && !viaRc && !programs.core.has(parent.programId)) {
      return void unresolved(l, name, `Core Trade reached by CPI from ${parent.programId}, which is not a configured RiskController: trader not attributable`);
    }
    // the row is the pflL party's (volume is not doubled)
    let trader = longOwner;
    let traderPfl = longPfl;
    let traderBuys = pflLBuys(mode);
    let rcDetail: Record<string, unknown> = {};
    let utilFeeBps: bigint | null = null;
    let logQty: bigint | null = null;
    let logPx: bigint | null = null;
    if (rcParent) {
      const parent = rcParent;
      const rcOp = parent.data[0];
      if (rcOp === RC_OP.Drain || rcOp === RC_OP.Split) {
        // internal LP/receiver moves: the RC op's own instruction produced the rc_drain / rc_split event; never a user trade
        out.ignored.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program: "core", op: CORE_OP.Trade, name: `Trade (RC ${rcOp === RC_OP.Drain ? "Drain" : "Split"} internal move)` });
        return;
      }
      if (rcOp !== RC_OP.Trade) return void unresolved(l, name, `Core Trade under RiskController op ${rcOp}: not a known RC trade path`);
      if (parent.accounts.length < RC_TRADE.minAccounts || parent.data.length < 24) {
        return void unresolved(l, name, `RC Trade shape ${parent.data.length} data bytes / ${parent.accounts.length} accounts (need >= 24 / ${RC_TRADE.minAccounts})`);
      }
      const takerBuys = parent.data[1] === 1;
      const takerPfl = parent.accounts[RC_TRADE.takerPfl];
      const takerOwner = parent.accounts[RC_TRADE.takerOwner];
      const rcPda = parent.accounts[RC_TRADE.rcPda];
      // cross-check against the Core call the RC built (cpiTrade: buyer is pflL; the LP side's owner is the RC PDA)
      const takerIsL = takerBuys;
      const coreTakerPfl = takerIsL ? longPfl : shortPfl;
      const coreTakerOwner = takerIsL ? longOwner : shortOwner;
      const coreRcOwner = takerIsL ? shortOwner : longOwner;
      if (mode !== TRADE_MODE.NETTED || coreTakerPfl !== takerPfl || coreTakerOwner !== takerOwner || coreRcOwner !== rcPda) {
        return void unresolved(l, name, `RC Trade does not match its Core call (mode ${mode}, takerBuys ${takerBuys}): taker portfolio/owner/rcPda disagree`);
      }
      trader = takerOwner;
      traderPfl = takerPfl;
      traderBuys = takerBuys;
      const fl = classifyRcFill(frameEvents(locs.find((x) => x.ix === parent)!));
      if (fl.fill) {
        // EVT_FILL (fill layout) must agree with the instruction the Core executed; if it does not, neither is trusted
        if (fl.fill.qty !== qty || fl.fill.px !== execPrice || fl.fill.takerBuys !== takerBuys) {
          return void unresolved(l, name, `EVT_FILL (qty ${fl.fill.qty}, px ${fl.fill.px}, buys ${fl.fill.takerBuys}) != Core Trade (qty ${qty}, px ${execPrice}, takerBuys ${takerBuys})`);
        }
        utilFeeBps = fl.fill.utilFeeBps;
        logQty = fl.fill.qty;
        logPx = fl.fill.px;
      }
      const route = frameEvents(locs.find((x) => x.ix === parent)!).find((e) => e.tag === 161);
      rcDetail = {
        via: "RiskController",
        rc_program: parent.programId,
        rc_cfg: parent.accounts[0],
        taker_buys: takerBuys,
        taker_portfolio: takerPfl,
        lp_portfolio: parent.accounts[4],
        rc_pda: rcPda,
        reduce_only: (parent.data[3] & 1) === 1,
        requested_qty: u64(parent.data, 8).toString(),
        limit_px_e6: u64(parent.data, 16).toString(),
        evt_fill_seen: fl.fill !== null,
        evt_gate: fl.gate ? { w_after: fl.gate.wAfter.toString(), n_cap: fl.gate.nCap.toString(), rc_long: fl.gate.rcLong.toString(), rc_short: fl.gate.rcShort.toString() } : null,
        util_fee_bps: utilFeeBps === null ? null : utilFeeBps.toString(),
        exit_case: route ? route.fields.exitCase.toString() : null,
      };
    }
    let priceE6 = execPrice;
    if (priceE6 === 0n) {
      const m = snap(market);
      // only the pre-trade state is the mark at the trade: a head-state `post` is today's mark, never the price of this fill
      const mk = readMarket(m.pre);
      if (!mk) return void unresolved(l, name, "execPrice 0 (= at mark) and no pre-trade market state to read the mark from");
      priceE6 = mk.markPrice;
    }
    if (qty <= 0n || priceE6 <= 0n) return void unresolved(l, name, `qty ${qty} / price ${priceE6} not positive`);
    let fee = feeOf(market);
    let feeEstimated = false;
    if (viaRc && fee.atoms === null) {
      // no market pre/post: fall back to the Core's own fee rule on the one fee-affecting instruction, tradeFeeBps of whatever
      // market snapshot exists. An ESTIMATE (a netted fill may close part of its size fee-free), flagged as such in the event.
      const mk = readMarket(snap(market).post) ?? readMarket(snap(market).pre);
      if (mk && mk.tradeFeeBps > 0n && (marketTouches.get(market) ?? 0) === 1) {
        const notional = (qty * priceE6 + BigInt(E6) - 1n) / BigInt(E6);
        fee = { atoms: (notional * mk.tradeFeeBps + 9_999n) / 10_000n, why: null };
        feeEstimated = true;
      }
    }
    out.trades.push({
      slab_address: market,
      trader,
      side: traderBuys ? "long" : "short",
      size: qty.toString(),
      price: Number(priceE6) / E6,
      fee: fee.atoms === null ? 0 : usd(fee.atoms),
      tx_signature: tx.signature,
      asset_index: 0,
      leg_index: fillOrdinal,
      is_liquidation: false,
      size_provenance: "legacy_unverified",
      created_at: blockTime ?? undefined,
    });
    if (fee.atoms === null) unresolved(l, name, `fee not attributed (${fee.why}); trades.fee written as 0`, true);
    else if (feeEstimated) unresolved(l, name, "fee is an ESTIMATE (tradeFeeBps x notional, one fee-affecting instruction); no market pre/post state to measure it", true);
    event(l, "fill", {
      slab_address: market,
      actor: trader,
      subject: traderPfl,
      amount: qty.toString(),
      detail: {
        op: "Trade",
        mode,
        fill_ordinal: fillOrdinal,
        exec_price_e6: priceE6.toString(),
        at_mark: execPrice === 0n,
        fee_atoms: fee.atoms === null ? null : fee.atoms.toString(),
        fee_provenance: fee.atoms === null ? "unknown" : feeEstimated ? "bps_estimate" : "market_reward_accrued_delta",
        dex,
        long_portfolio: longPfl,
        long_owner: longOwner,
        short_owner: shortOwner,
        short_portfolio: shortPfl,
        ...(logQty !== null && logPx !== null ? { evt_fill_qty: logQty.toString(), evt_fill_px_e6: logPx.toString() } : {}),
        ...rcDetail,
      },
    }, FILL_INNER_BASE + fillOrdinal);
    fillOrdinal++;
  }

  // =====================================================================================================================
  // op 12 Liquidate: accounts [dex, market, victimPfl, liquidatorToken, mint, vault, tokenProgram, (mode 1: liqPfl, liqOwner(S))];
  // data [12] or [12, mode, reqQty u64 @2].
  // =====================================================================================================================
  function decodeLiquidate(l: Loc): void {
    const d = l.ix.data;
    const a = l.ix.accounts;
    const name = "Liquidate";
    if (!shape(l, name, 1, 7)) return;
    const mode = d.length >= 2 ? d[1] : 0;
    const reqQty = d.length >= 10 ? u64(d, 2) : 0n;
    const [dex, market, victimPfl, liqTok] = a;
    // the victim's PRE / POST are those of the whole transaction: when another Core instruction names the same portfolio (a second Liquidate, a Trade), the close is not this call's alone (audit #576)
    if (locs.some((x) => x !== l && programs.core.has(x.ix.programId) && !outOfScope.has(x.ix) && POSITION_CHANGING_OPS.has(x.ix.data[0]) && x.ix.accounts.includes(victimPfl))) return void unresolved(l, name, "another Core instruction of this transaction names the same portfolio: the closed size is not attributable to this call");
    const vPre = readPortfolio(snap(victimPfl).pre);
    const vPost = readPortfolio(snap(victimPfl).post);
    const mk = readMarket(snap(market).post) ?? readMarket(snap(market).pre);
    if (!vPre || !vPost || !mk) return void unresolved(l, name, "victim portfolio before/after or market state not available");
    const legPre = vPre.legs.find((x) => x.market === market && x.side !== SIDE.FLAT);
    if (!legPre) return void unresolved(l, name, "victim has no open leg on this market in the PRE state");
    const legPost = vPost.legs.find((x) => x.market === market && x.side !== SIDE.FLAT);
    const closed = legPre.rawBasis - (legPost ? legPost.rawBasis : 0n);
    if (closed <= 0n) return void unresolved(l, name, "victim leg did not shrink");
    const fee = namedOutside(l, liqTok) ? null : tokenChange(liqTok); // an unrelated transfer into the same token account would inflate it: unknown, not guessed
    const row: IndexerTradeRow = {
      slab_address: market,
      trader: vPre.owner,
      side: legPre.side === SIDE.LONG ? "long" : "short",
      size: closed.toString(),
      price: Number(mk.markPrice) / E6,
      fee: fee !== null && fee > 0n ? usd(fee) : 0,
      tx_signature: tx.signature,
      asset_index: 0,
      leg_index: LIQ_LEG_BASE + l.ixIndex * 100 + liqOrdinal, // counts through the transaction: no cap
      is_liquidation: true,
      size_provenance: null,
      created_at: blockTime ?? undefined,
    };
    liqOrdinal++;
    out.trades.push(row);
    if (fee === null) unresolved(l, name, "liquidator token balance change not in the transaction meta, or the token account is named by another instruction; fee written as 0", true);
    event(l, "liquidation", {
      slab_address: market,
      actor: vPre.owner,
      subject: victimPfl,
      amount: closed.toString(),
      detail: {
        mode,
        requested_qty: reqQty.toString(),
        closed_raw: closed.toString(),
        victim_side: legPre.side === SIDE.LONG ? "long" : "short",
        mark_price_e6: mk.markPrice.toString(),
        liquidator_fee_atoms: fee === null ? null : fee.toString(),
        liquidator_token: liqTok,
        takeover_portfolio: mode === 1 ? a[7] ?? null : null,
        takeover_owner: mode === 1 ? a[8] ?? null : null,
        victim_capital_before: vPre.capital.toString(),
        victim_capital_after: vPost.capital.toString(),
        dex,
      },
    });
  }

  // =====================================================================================================================
  // op 2 CreateMarket: accounts [dex, market, mint, oracleAuth]; data [2, initPrice@1, imBps@9, mmBps@17, liqFeeBps@25,
  // tradeFeeBps@33, maxMoveBps@41, maxOi@49, reserved@57, maxStaleness@65, minMm@73, (rewardRecipient@81, fundingCfg@113,
  // maxFrontBps u16 @121, insuranceAuth@123, bufferAuth@155)] (instructions.ts createMarket :117-145).
  // =====================================================================================================================
  function decodeCreateMarket(l: Loc): void {
    const d = l.ix.data;
    const a = l.ix.accounts;
    const name = "CreateMarket";
    if (!shape(l, name, 81, 4)) return;
    const [dex, market, mint, oracleAuth] = a;
    const initPrice = u64(d, 1);
    const imBps = u64(d, 9);
    const mmBps = u64(d, 17);
    const tradeFeeBps = u64(d, 33);
    // Launcher v10: a market is OURS only when Core CreateMarket was reached by Launcher Op 1 LaunchMarket
    // [cfg, record, creator(S), percolator, dex, market, mint, oracleAuth, splitPda, ...] (client/launcher.ts `launchMarket`). Then the
    // creator is the real creator (not the fee payer, who may be a relayer) and the market starts "unverified" until Op 3 Activate.
    const launcherMode = (programs.launcher?.size ?? 0) > 0;
    const lp = l.parent !== null && programs.launcher?.has(l.parent.programId) ? l.parent : null;
    const viaLauncher = lp !== null && lp.data[0] === LAUNCHER_OP.LaunchMarket && lp.accounts.length >= 9 && lp.accounts[5] === market;
    if (launcherMode && lp !== null && !viaLauncher) return void unresolved(l, name, "Core CreateMarket under a Launcher instruction that is not a well-formed LaunchMarket (Op 1, market = account 5)");
    const creator = viaLauncher ? lp!.accounts[2] : tx.feePayer;
    if (!creator) return void unresolved(l, name, "no fee payer to name as deployer");
    const listed = !launcherMode || viaLauncher;
    const post = readMarket(snap(market).post);
    const marketId = post ? post.marketId.toString() : null;
    const keyOpt = (off: number): string | null => (d.length >= off + 32 && d.subarray(off, off + 32).some((x) => x !== 0) ? keyAt(d, off) : null);
    const price = asNumber(initPrice);
    if (listed) out.markets.push({
      marketId,
      row: {
        slab_address: market,
        // The Lean market has no base-token mint: this is the DEX's COLLATERAL mint. Identity (symbol/name/logo) comes from the
        // oracle feed and is resolved elsewhere; the defaults below are the indexer's "unknown" placeholders.
        mint_address: mint,
        symbol: "UNKNOWN",
        name: "Unknown Token",
        decimals: 6,
        // CreateMarket reads no signer (instructions.ts :117-120): the creator is ASSUMED to be the transaction's fee payer, which
        // is the same rule the Rust indexer uses (autoMarketFields.findSlabCreator: the signer of the creation transaction).
        deployer: creator,
        oracle_authority: oracleAuth,
        initial_price_e6: price,
        max_leverage: imBps > 0n ? Math.max(1, Math.floor(10_000 / Number(imBps))) : 1,
        trading_fee_bps: Number(tradeFeeBps),
        lp_collateral: null,
        matcher_context: null,
        status: viaLauncher ? "unverified" : "active",
        logo_url: null,
      },
    });
    event(l, "market_created", {
      slab_address: market,
      actor: creator,
      subject: dex,
      detail: {
        listed,
        via: viaLauncher ? "Launcher" : launcherMode ? "core_direct" : "core",
        launcher_record: viaLauncher ? lp!.accounts[1] : null,
        fee_payer: tx.feePayer,
        market_id: marketId,
        mint,
        oracle_auth: oracleAuth,
        init_price_e6: initPrice.toString(),
        im_bps: imBps.toString(),
        mm_bps: mmBps.toString(),
        liq_fee_bps: u64(d, 25).toString(),
        trade_fee_bps: tradeFeeBps.toString(),
        max_move_bps: u64(d, 41).toString(),
        max_oi: u64(d, 49).toString(),
        max_staleness: u64(d, 65).toString(),
        min_mm: u64(d, 73).toString(),
        reward_recipient: keyOpt(81),
        funding_cfg: d.length >= 121 ? u64(d, 113).toString() : "0",
        max_front_bps: d.length >= 123 ? (d[121] | (d[122] << 8)).toString() : "0",
        insurance_auth: keyOpt(123),
        buffer_auth: keyOpt(155),
      },
    });
  }

  // =====================================================================================================================
  // op 6 DepositCollateral: [dex, portfolio, depositor(S), sourceToken, mint, vault, tokenProgram], data [6, amount]
  // op 7 WithdrawCollateral: [dex, portfolio, owner(S), destToken, mint, vault, tokenProgram], data [7, amount]
  // =====================================================================================================================
  function eventDisagrees(l: Loc, name: string, amount: bigint): boolean {
    const w = coreWords(l);
    if (!w || w[0] === amount) return false;
    unresolved(l, name, `instruction amount ${amount} != the Core's event amount ${w[0]}`);
    return true;
  }
  function decodeCollateralMove(l: Loc, deposit: boolean): void {
    const name = deposit ? "DepositCollateral" : "WithdrawCollateral";
    if (!shape(l, name, 9, 7)) return;
    const a = l.ix.accounts;
    const amount = u64(l.ix.data, 1);
    if (eventDisagrees(l, name, amount)) return;
    // Cross-check the instruction amount against what THIS call moved through the DEX vault (its own SPL transfer CPI).
    const moved = movedAmount(l, deposit, a[3], a[5], a[6]);
    const vaultDelta = moved.amount;
    if (vaultDelta !== null && vaultDelta !== amount) {
      return void unresolved(l, name, `instruction amount ${amount} != dex vault token balance change ${vaultDelta} (read from: ${moved.by})`);
    }
    const owner = readPortfolio(snap(a[1]).post ?? snap(a[1]).pre)?.owner ?? null;
    const rcP = isRc(l.parent) ? l.parent : null;
    if (deposit && rcP && rcP.data[0] === RC_OP.Split && rcP.accounts.length >= RC_SPLIT.minAccounts) {
      // RC Split's receiver top-up (v8b): the holder's tokens, deposited by the RC into the receiver portfolio. Not a user deposit
      // into the user's own portfolio, so it is its own kind and the actor is the holder (who signed the Split), not the rcPda.
      const top = frameEvents(locs.find((x) => x.ix === rcP)!).find((e) => e.tag === 168);
      event(l, "rc_topup", {
        slab_address: rcP.accounts[3],
        actor: rcP.accounts[RC_SPLIT.holderOwner],
        subject: a[1],
        amount: amount.toString(),
        detail: { dex: a[0], receiver_portfolio: a[1], holder_token: a[3], vault: a[5], side: top ? top.fields.side.toString() : null, rx_held_after: top ? top.fields.rxHeld.toString() : null, verified_by_token_delta: vaultDelta !== null },
      });
      return;
    }
    event(l, deposit ? "collateral_deposit" : "collateral_withdraw", {
      actor: a[2],
      subject: a[1],
      amount: amount.toString(),
      detail: {
        dex: a[0],
        portfolio_owner: owner,
        [deposit ? "source_token" : "dest_token"]: a[3],
        vault: a[5],
        verified_by_token_delta: vaultDelta !== null,
      },
    });
  }

  // op 8 DepositInsurance / 9 WithdrawInsurance / 24 DepositBuffer / 25 WithdrawBuffer:
  // [dex, market, authority-or-depositor(S), token, mint, vault, tokenProgram], data [op, amount]
  function decodeMarketPoolMove(l: Loc, op: number): void {
    const name = CORE_NAMES[op];
    if (!shape(l, name, 9, 7)) return;
    const a = l.ix.accounts;
    const amount = u64(l.ix.data, 1);
    if (eventDisagrees(l, name, amount)) return;
    const deposit = op === CORE_OP.DepositInsurance || op === CORE_OP.DepositBuffer;
    const moved = movedAmount(l, deposit, a[3], a[5], a[6]);
    const vaultDelta = moved.amount;
    if (vaultDelta !== null && vaultDelta !== amount) {
      return void unresolved(l, name, `instruction amount ${amount} != dex vault token balance change ${vaultDelta} (read from: ${moved.by})`);
    }
    const kind: LeanEventKind =
      op === CORE_OP.DepositInsurance ? "insurance_deposit" : op === CORE_OP.WithdrawInsurance ? "insurance_withdraw" : op === CORE_OP.DepositBuffer ? "buffer_deposit" : "buffer_withdraw";
    event(l, kind, { slab_address: a[1], actor: a[2], amount: amount.toString(), detail: { dex: a[0], token: a[3], vault: a[5], verified_by_token_delta: vaultDelta !== null } });
  }

  // op 21 ClaimReward: [dex, market, rewardAuth(S), mint, vault, destToken, tokenProgram], data [21, amount] (0 = all)
  function decodeClaimReward(l: Loc): void {
    const name = "ClaimReward";
    if (!shape(l, name, 9, 7)) return;
    const a = l.ix.accounts;
    const requested = u64(l.ix.data, 1);
    // a[4] = reward vault, a[5] = destination token account: this call's own transfer, else the tx-wide change when unambiguous
    const paid = coreWords(l)?.[0] ?? childTransfer(l, a[4], a[5], a[6]) ?? (moveTouches(a[5]) === 1 ? tokenChange(a[5]) : null);
    if (paid === null || paid <= 0n) return void unresolved(l, name, "paid amount not in the transaction's token balance changes (requested 0 = all)");
    event(l, "reward_claim", { slab_address: a[1], actor: a[2], amount: paid.toString(), detail: { dex: a[0], requested: requested.toString(), dest_token: a[5] } });
  }

  // op 17 ClaimResolved: [dex, market, portfolio]
  function decodeClaimResolved(l: Loc): void {
    if (!shape(l, "ClaimResolved", rw ? 2 : 1, rw ? 2 : 3)) return;
    const a = l.ix.accounts;
    const [dex, market, pfl] = rw ? [dexKey, a[0], a[1]] : [a[0], a[1], a[2]];
    const pre = readPortfolio(snap(pfl).pre);
    const post = readPortfolio(snap(pfl).post);
    const gain = coreWords(l)?.[1];
    event(l, "resolved_claim", {
      slab_address: market,
      subject: pfl,
      actor: (post ?? pre)?.owner ?? null,
      amount: pre && post && post.capital >= pre.capital ? (post.capital - pre.capital).toString() : null,
      detail: { dex, ...(gain !== undefined ? { gain_claimed: gain.toString() } : {}) },
    });
  }

  // op 13 ClearDeadLeg: [dex, market, portfolio, ...other markets]
  function decodeClearDeadLeg(l: Loc): void {
    if (!shape(l, "ClearDeadLeg", 1, rw ? 2 : 3)) return;
    // [dex, market, portfolio, ...]; rewrite-v1: [market, portfolio]
    const a = rw ? [dexKey ?? "", l.ix.accounts[0], l.ix.accounts[1]] : l.ix.accounts;
    const pre = readPortfolio(snap(a[2]).pre);
    const post = readPortfolio(snap(a[2]).post);
    const kept = ctx?.clearedUnits?.(tx.signature, a[2], a[1]);
    const units = coreWords(l)?.[1] ?? (kept != null ? BigInt(kept) : undefined); // rewrite-v1 logs the units it cleared; a later reading of the same transaction can come without the log
    const legPre = pre?.legs.find((x) => x.market === a[1] && x.side !== SIDE.FLAT);
    const legPost = post?.legs.find((x) => x.market === a[1] && x.side !== SIDE.FLAT);
    const stateSide = legPre ? (legPre.side === SIDE.LONG ? "long" : "short") : null;
    const opened = (pre ?? post)?.owner ?? ctx?.ownerOfPortfolio(a[2], tx.slot) ?? null;
    const owner = opened && holderOf(l, opened);
    // wind-down evidence: a StartWindDown of this market earlier in this transaction, or a recorded one in an EARLIER slot (the ingest looks one up and records it when the
    // clear is not known to follow one). The instruction alone is no evidence: Core's handleClearDeadLeg (TradeAndLiqOps.lean:382) accepts STATUS_ACTIVE and STATUS_WINDDOWN.
    // The market's windDownSlot is not used: the deployed Core (a653dcf) never writes it (StartWindDown only sets the status; the live market reads status 1, windDownSlot 0).
    const sameTxWindDown = locs.some((x) => x.seq < l.seq && isCore(x) && x.ix.data[0] === CORE_OP.StartWindDown && x.ix.accounts[0] === a[1]);
    const windDown = sameTxWindDown || (ctx?.windDownSlot(a[1]) ?? Infinity) < tx.slot;
    // the RiskController's SyncRec of this portfolio in the same transaction logs the record it clamped (raw basis before / after)
    const sync = locs.map((x) => (isRc(x.ix) && x.ix.data[0] === RC_OP.SyncRec && x.ix.accounts[2] === a[2] && x.ix.accounts[3] === a[1] ? frameEvents(x).find((e) => e.tag === 157) : undefined)).find((e) => e !== undefined);
    let size: bigint | null = legPre ? legPre.rawBasis - (legPost ? legPost.rawBasis : 0n) : null;
    let side: "long" | "short" | null = stateSide;
    let evidence: "fills_net+evt_sync" | "fills_net" | "state" | null = size !== null ? "state" : null;
    let why: string | null = null;
    if (size === null && windDown && owner && ctx) {
      const net = ctx.netPosition(a[2], a[1], { slot: tx.slot, signature: tx.signature });
      if (net === null) why = "the recorded fills of this portfolio are not known to be its whole position (history incomplete, a liquidation / unresolved / short-side / LP-side fill, or a same-slot event)";
      else if (net === 0n) why = "recorded fills net to zero: no position to attribute";
      else if (units !== undefined && units !== (net < 0n ? -net : net)) why = `the Core cleared ${units} units, the recorded fills net ${net}`;
      else if (sync && sync.fields.recBefore !== (net < 0n ? -net : net)) why = `RiskController record ${sync.fields.recBefore} != recorded fills net ${net}`;
      else {
        size = net < 0n ? -net : net;
        side = net < 0n ? "short" : "long";
        evidence = sync ? "fills_net+evt_sync" : "fills_net";
      }
    }
    // several clears in one instruction: the first keeps the number that a clear alone has
    const nth = locs.filter((x) => x.ixIndex === l.ixIndex && x.seq < l.seq && isCore(x) && x.ix.data[0] === CORE_OP.ClearDeadLeg).length, leg = WIND_DOWN_LEG_BASE + l.ixIndex + 1000 * nth;
    event(l, "dead_leg_cleared", {
      slab_address: a[1],
      subject: a[2],
      actor: owner,
      amount: size !== null ? size.toString() : units !== undefined ? units.toString() : null,
      detail: { dex: a[0], side, wind_down: windDown, ...(units !== undefined ? { units: units.toString() } : {}), ...(nth ? { leg_index: leg } : {}), ...(evidence ? { size_evidence: evidence } : {}) },
    });
    if (windDown && size !== null && side !== null && owner) {
      out.trades.push({
        slab_address: a[1],
        trader: owner,
        side: side === "long" ? "short" : "long", // direction of the closing trade
        size: size.toString(),
        price: null, // ClearDeadLeg carries no price and the chain shows none in this transaction
        fee: 0,
        tx_signature: tx.signature,
        asset_index: 0,
        leg_index: leg,
        is_liquidation: false,
        size_provenance: "legacy_unverified",
        created_at: blockTime ?? undefined,
        kind: "wind_down_close",
        closed_side: side,
        size_evidence: evidence!,
      });
    } else if (windDown) unresolved(l, "ClearDeadLeg", `wind-down close not recorded as a trade: ${why ?? "owner, side or size not known"}`);
  }

  // op 19 CloseAccount: [account, authority(S), destination]; what was closed is read from the account's magic
  function decodeCloseAccount(l: Loc): void {
    if (!shape(l, "CloseAccount", 1, 3)) return;
    const a = l.ix.accounts;
    const pre = snap(a[0]).pre;
    const kind = pre && pre.length >= 4 ? (u32(pre, 0) === MAGIC.PORTFOLIO ? "portfolio" : u32(pre, 0) === MAGIC.MARKET ? "market" : "unknown") : null;
    event(l, "account_close", {
      slab_address: kind === "market" ? a[0] : null,
      subject: a[0],
      actor: a[1],
      detail: { account_kind: kind, destination: a[2], owner: kind === "portfolio" ? readPortfolio(pre)?.owner ?? null : null },
    });
  }

  // =====================================================================================================================
  // PercolatorVault: op 2 DepositVault [vault, receipt, depositor(S), sourceToken, ...] data [2, amount, minSharesOut];
  // op 3 WithdrawVault [vault, receipt, owner(S), destToken, ...] data [3, burn]; op 5 RequestWithdrawVault [vault, receipt,
  // owner(S), ...] data [5, shares]; op 6 CancelWithdrawVault [vault, receipt, owner(S)]  (percolator-vault.ts :190-258).
  // Mapped to the existing `lp_vault_events` shape so the Earn cost-basis fold and the KPI view kpi_lp_depositors_weekly read them.
  // =====================================================================================================================
  function decodeVault(l: Loc): void {
    const d = l.ix.data;
    const a = l.ix.accounts;
    const op = d[0];
    const name = VAULT_NAMES[op] ?? `vault op${op}`;
    const base = { signature: tx.signature, ixIndex: l.innerIndex < 0 ? l.ixIndex : 1000 * (l.ixIndex + 1) + l.innerIndex, slot: tx.slot, blockTime: tx.blockTime, programId: l.ix.programId, market: null, lpMint: null, domain: null } as const;
    const mk = (kind: LpVaultEvent["kind"], user: string, collateralAtoms: bigint, lpAmount: bigint | null): void => {
      out.lpVaultEvents.push({ ...base, kind, registry: a[0], user, collateralAtoms, lpAmount });
    };
    switch (op) {
      case VAULT_OP.DepositVault: {
        if (!shape(l, name, 17, 4)) return;
        const amount = u64(d, 1);
        const src = tokenChange(a[3]);
        if (src !== null && -src !== amount) return void unresolved(l, name, `instruction amount ${amount} != depositor token balance change ${src}`);
        const pre = readPvReceipt(snap(a[1]).pre);
        const post = readPvReceipt(snap(a[1]).post);
        // shares minted = receipt.shares POST - PRE (a fresh receipt has no PRE: 0). Not readable -> null (basis-unknown, never guessed).
        const minted = post ? post.shares - (pre ? pre.shares : 0n) : null;
        mk("deposit", a[2], amount, minted);
        break;
      }
      case VAULT_OP.WithdrawVault: {
        if (!shape(l, name, 9, 4)) return;
        const burn = u64(d, 1);
        // [.., destToken @3, .., dexVault @8, tokenProgram @9]: this call's own payout, else the tx-wide change when no other vault op shares the destination
        const got = childTransfer(l, a[8], a[3], a[9]) ?? (vaultOpsNaming(a[3]) === 1 && !namedOutside(l, a[3]) ? tokenChange(a[3]) : null);
        if (got === null || got < 0n) return void unresolved(l, name, "payout (dest token balance change) not in the transaction meta");
        mk("execute_redeem", a[2], got, burn);
        break;
      }
      case VAULT_OP.SettleMaturedWithdrawVault: {
        // permissionless: the accounts of Op 3 with an owner who does not sign; data is [9], the burn is the receipt's whole queued request
        if (!shape(l, name, 1, 11)) return;
        const pre = readPvReceipt(snap(a[1]).pre);
        const got = childTransfer(l, a[8], a[3], a[9]) ?? (vaultOpsNaming(a[3]) === 1 && !namedOutside(l, a[3]) ? tokenChange(a[3]) : null);
        if (got === null || got < 0n) return void unresolved(l, name, "payout (dest token balance change) not in the transaction meta");
        mk("execute_redeem", a[2], got, pre ? pre.pendingWithdrawShares : null); // no receipt state: burn unknown, never guessed
        break;
      }
      case VAULT_OP.RequestWithdrawVault:
        if (!shape(l, name, 9, 3)) return;
        mk("request_redeem", a[2], 0n, u64(d, 1));
        break;
      case VAULT_OP.CancelWithdrawVault: {
        if (!shape(l, name, 1, 3)) return;
        // the newer vault logs the returned shares (EVT_PV_CANCEL_WITHDRAW); the older one logs nothing
        mk("cancel_redeem", a[2], 0n, frameEvents(l).find((e) => e.tag === 66)?.fields.shares ?? readPvReceipt(snap(a[1]).pre)?.pendingWithdrawShares ?? null);
        break;
      }
      case VAULT_OP.InitVault:
        if (shape(l, name, 1, 1)) event(l, "vault_init", { subject: a[0], actor: a[1] ?? null, detail: { dex: a[2] ?? null, vault_portfolio: a[3] ?? null } });
        break;
      default:
        // SetVaultMatcher / VaultTakeoverLiquidate / Request- and CancelVaultAmmExit: no user-visible money fact (UNHANDLED by design)
        if (VAULT_NAMES[op] === undefined) unknownInstruction(l, "vault", op);
        else out.ignored.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program: "vault", op, name });
    }
  }
  function vaultOpsNaming(account: string): number {
    return locs.filter((x) => programs.vault?.has(x.ix.programId) && x.ix.accounts.includes(account)).length;
  }
  /** An opcode this build does not know (a newer program): stored and served as unknown, never dropped. */
  function unknownInstruction(l: Loc, program: "core" | "vault" | "insurance", op: number): void {
    event(l, "unknown_instruction", { detail: { program, program_id: l.ix.programId, op, accounts: l.ix.accounts, data_len: l.ix.data.length } });
  }

  // =====================================================================================================================
  // Companion modules' own events (insurance tags 51-57, vault tags 65-66, reward tags 41-44, ...), read from the logs.
  // =====================================================================================================================
  function decodeCompanions(): void {
    for (const e of logEvents) {
      // read by decodeRelay (halt / register / retire / holdNotActive; crank + live hold are ignored here), except a tag it does not know
      if (e.module === "feedRelay" && e.name !== UNKNOWN_EVENT) continue;
      const frame = byFrame[e.invokeSeq]?.ix.programId === e.program ? byFrame[e.invokeSeq].ix : null;
      if (e.module === "vault" && frame && outOfScope.has(frame)) continue; // another Dex's vault
      // the withdraw-queue events name nobody: the receipt and its owner are accounts of the emitting instruction
      const queue = frame && e.module === "vault" ? { receipt: frame.accounts[1], owner: frame.accounts[2] }
        : frame && e.tag === 56 ? { receipt: frame.accounts[0], owner: frame.accounts[1] }
        : frame && (e.tag === 55 || e.tag === 57) && e.module === "insurance" ? { receipt: frame.accounts[1], owner: frame.accounts[2] }
        : null;
      out.events.push({
        signature: tx.signature,
        ix_index: -1,
        inner_index: e.logIndex,
        kind: COMPANION_KIND[e.module],
        slab_address: null,
        actor: queue?.owner ?? null,
        subject: queue?.receipt ?? null,
        amount: e.name === "EVT_INS_DEPOSIT" ? (e.fields.amount ?? null)?.toString() ?? null : e.name === "EVT_INS_WITHDRAW" ? (e.fields.payout ?? null)?.toString() ?? null : null,
        detail: { event: e.name, tag: e.tag, program: e.program, fields: Object.fromEntries(Object.entries(e.fields).map(([k, v]) => [k, v.toString()])) },
        slot: tx.slot,
        block_time: blockTime,
      });
    }
  }

  // =====================================================================================================================
  // FeedRelay v3. Op 3 `Crank` [cfg, market, source, relayPda, percolator, root] CPIs Core Op 4 UpdateOracle [market, oracleAuth =
  // relayPda] data [4, newPrice u64 @1, fundSign u8 @9, fundE6 u64 @10] (Core SimpleOps.lean handleUpdateOracle :179-196): THAT CPI is
  // the price + funding step the relay pays, and the only place the units are visible. EVT_CRANK (123) repeats (newPrice, fundSign,
  // fundE6) and adds the relay's crank counter. NOT derivable without account state: the funding in collateral atoms each position
  // paid or received (needs open interest / K accumulators), the market's previous mark, and the relay's carried (unpaid) funding.
  // =====================================================================================================================
  function decodeRelayCrankUpdate(l: Loc): void {
    const name = "UpdateOracle";
    if (!shape(l, name, 18, 2)) return;
    const relay = l.parent!;
    const d = l.ix.data;
    const market = l.ix.accounts[0];
    const price = u64(d, 1);
    const fundSign = d[9];
    const fundE6 = u64(d, 10);
    const frame = frameEvents(locs.find((x) => x.ix === relay)!);
    const crank = frame.find((e) => e.tag === 123);
    if (crank && (crank.fields.newPrice !== price || crank.fields.fundE6 !== fundE6 || Number(crank.fields.fundSign) !== fundSign)) {
      return void unresolved(l, name, `EVT_CRANK (price ${crank.fields.newPrice}, fundSign ${crank.fields.fundSign}, fundE6 ${crank.fields.fundE6}) != the Core UpdateOracle it CPI'd (${price}, ${fundSign}, ${fundE6})`);
    }
    // From the upgrade on (percolator-lean #406) — and always under rewrite-v1 (NewPrice.lean) — both sides of this call count in K units, 10,000 per price unit.
    const K_SCALE = 10_000n, fundK = tx.slot >= (programs.relayKUnitsFromSlot ?? (rw ? 0 : Infinity)) ? fundE6 : fundE6 * K_SCALE;
    const units = (k: bigint): string => (k % K_SCALE === 0n ? `${k / K_SCALE}` : `${k / K_SCALE}.${(k % K_SCALE).toString().padStart(4, "0").replace(/0+$/, "")}`);
    event(l, "relay_crank", {
      slab_address: market,
      actor: tx.feePayer,
      subject: relay.accounts[0] ?? null,
      amount: (fundK / K_SCALE).toString(), // whole price units, rounded down; fund_k is exact
      detail: {
        price_e6: price.toString(),
        fund_sign: fundSign,
        fund_units_e6: units(fundK),
        fund_k: fundK.toString(),
        funded: fundE6 > 0n,
        crank_count: crank ? crank.fields.crankCount.toString() : null,
        relay_program: relay.programId,
        relay_cfg: relay.accounts[0] ?? null,
        source: relay.accounts[2] ?? null,
        evidence: crank ? "core_ix+evt_crank" : "core_ix",
      },
    });
  }

  function decodeRelay(): void {
    for (const l of locs) {
      if (!programs.feedRelay?.has(l.ix.programId) || l.ix.data.length < 1) continue;
      const op = l.ix.data[0];
      const a = l.ix.accounts;
      for (const e of frameEvents(l)) {
        const w = [e.fields.arg1, e.fields.arg2, e.fields.arg3, e.fields.arg4];
        const fields = Object.fromEntries(Object.entries(e.fields).map(([k, v]) => [k, v.toString()]));
        switch (e.tag) {
          case 122: // SetHalt (op 2) flips the halt bit; InitRelay (op 0) logs [0, mode]
            if (op === 2) event(l, "relay_halt", { actor: a[1] ?? null, subject: a[0] ?? null, detail: { halted: w[0] === 1n, relay_cfg: a[0] ?? null } });
            else out.ignored.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program: "relay", op, name: "EVT_HALT (InitRelay)" });
            break;
          case 125:
            event(l, "relay_register", { actor: a[1] ?? null, subject: a[2] ?? null, detail: { count: fields.count, feed_type: fields.feedType, root: a[0] ?? null, source: a[2] ?? null } });
            break;
          case 126:
            event(l, "relay_retire", { actor: a[1] ?? null, subject: a[0] ?? null, detail: { idx: fields.idx, root: a[0] ?? null } });
            break;
          case 127:
            // target 0 = holdNotActive: the market is not ACTIVE (arg4 = its status), so the relay stopped pricing it. A live hold
            // (target > 0: gate refused, dt = 0, ...) is routine and written nowhere.
            if (w[0] === 0n) event(l, "relay_hold_not_active", { slab_address: a[1] ?? null, subject: a[0] ?? null, detail: { market_status: w[3].toString(), relay_cfg: a[0] ?? null } });
            else out.ignored.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program: "relay", op, name: "EVT_HOLD (live)" });
            break;
          case 123:
            out.ignored.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program: "relay", op, name: "EVT_CRANK (recorded from the Core UpdateOracle it CPI'd)" });
            break;
          default:
            out.ignored.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program: "relay", op, name: e.name });
        }
      }
    }
  }

  // ---- dispatch ----
  const rewritten = rw ? rewriteCoreHandlers({ tx, programs, locs, out, snap, shape, unresolved, event, feeOf, coreWords, isRc, frameEvents, logsReliable, seatWallet, closeSize: (leg, slab) => ctx?.closeSize?.(tx.signature, leg, slab) ?? null, blockTime, nextFill: (n) => (fillOrdinal += n) - n, nextLiq: (n) => (liqOrdinal += n) - n }) : null;
  for (const l of locs) {
    if (!isCore(l)) continue;
    const op = l.ix.data[0];
    const name = CORE_NAMES[op] ?? (rw && op === RW_OP.Takeover ? "Takeover" : rw && op === RW_OP.CloseMarket ? "CloseMarket" : `op${op}`);
    if (rewritten?.(l)) continue; // the ops whose data or accounts changed; the rest are read alike below
    switch (op) {
      case CORE_OP.TradeWithMatcher:
        decodeTradeWithMatcher(l);
        break;
      case CORE_OP.Trade:
        decodeBilateralTrade(l);
        break;
      case CORE_OP.Liquidate:
        decodeLiquidate(l);
        break;
      case CORE_OP.InitDex:
        if (shape(l, name, 12, 4)) event(l, "dex_init", { subject: l.ix.accounts[0], actor: l.ix.accounts[1], detail: { mint: l.ix.accounts[2], vault: l.ix.accounts[3], decimals: l.ix.data[2], allow_freeze: l.ix.data[3] } });
        break;
      case CORE_OP.CreateMarket:
        decodeCreateMarket(l);
        break;
      case CORE_OP.InitPortfolio:
        if (shape(l, name, 1, 3)) event(l, "portfolio_open", { subject: l.ix.accounts[1], actor: l.ix.accounts[2], detail: { dex: l.ix.accounts[0] } });
        break;
      case CORE_OP.DepositCollateral:
      case CORE_OP.WithdrawCollateral:
        decodeCollateralMove(l, op === CORE_OP.DepositCollateral);
        break;
      case CORE_OP.DepositInsurance:
      case CORE_OP.WithdrawInsurance:
      case CORE_OP.DepositBuffer:
      case CORE_OP.WithdrawBuffer:
        decodeMarketPoolMove(l, op);
        break;
      case CORE_OP.ClaimReward:
        decodeClaimReward(l);
        break;
      case CORE_OP.SetPortfolioMatcher:
        if (shape(l, name, 1, 2)) event(l, "matcher_bound", { subject: l.ix.accounts[0], actor: l.ix.accounts[1], detail: { matcher_ctx: l.ix.accounts[2] ?? null, unbind: l.ix.accounts.length < 3 } });
        break;
      case CORE_OP.StartWindDown:
        // permissionless (Core: stale oracle or deficit mode): whoever submitted it is the fee payer
        if (shape(l, name, 1, 1)) event(l, "market_winddown", { slab_address: l.ix.accounts[0], actor: tx.feePayer, detail: { permissionless: true } });
        break;
      case CORE_OP.ResolveMarket:
        if (shape(l, name, 1, 2)) event(l, "market_resolved", { slab_address: l.ix.accounts[1], detail: { dex: l.ix.accounts[0] } });
        break;
      case CORE_OP.ClaimResolved:
        decodeClaimResolved(l);
        break;
      case CORE_OP.ClearDeadLeg:
        decodeClearDeadLeg(l);
        break;
      case CORE_OP.CloseAccount:
        decodeCloseAccount(l);
        break;
      case CORE_OP.UpdateOracle:
        if (l.parent && programs.feedRelay?.has(l.parent.programId)) {
          decodeRelayCrankUpdate(l);
          break;
        }
        out.ignored.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program: "core", op, name });
        break;
      case CORE_OP.RefreshLeg:
        // Price ticks and per-slot leg settlement: high volume, no user-visible fact. Deliberately not stored.
        out.ignored.push({ ixIndex: l.ixIndex, innerIndex: l.innerIndex, program: "core", op, name });
        break;
      default:
        unresolved(l, name, `core op ${op} is not a live Core opcode (123 invalidInstruction on chain) or is not decoded`);
        if (CORE_NAMES[op] === undefined && !foreignOnlyTx) unknownInstruction(l, "core", op);
    }
  }
  // RiskController v8 internal LP / receiver moves: one event per RC instruction, never a trade (rewrite-v1 has no receivers: its ops 13 and 14 are SeatWithdraw and FastFill)
  for (const l of rw ? [] : locs) {
    if (!isRc(l.ix) || (l.ix.data[0] !== RC_OP.Drain && l.ix.data[0] !== RC_OP.Split) || outOfScope.has(l.ix)) continue;
    const a = l.ix.accounts;
    const frame = frameEvents(l);
    const ev = (tag: number) => frame.find((e) => e.tag === tag);
    const str = (e: SolLog64Event | undefined) => (e ? Object.fromEntries(Object.entries(e.fields).map(([k, v]) => [k, v.toString()])) : null);
    if (l.ix.data[0] === RC_OP.Drain) {
      if (!shape(l, "RC Drain", 2, 8)) continue;
      const e = ev(167);
      event(l, "rc_drain", {
        slab_address: a[3],
        actor: tx.feePayer,
        subject: a[l.ix.data[1] === 1 ? 5 : 6] ?? null,
        amount: e ? e.fields.qty.toString() : null,
        detail: { rc_cfg: a[0], side: l.ix.data[1] === 1 ? "long_receiver" : "short_receiver", lp_portfolio: a[4], landed: e ? e.fields.landed === 1n : null, exit_case: e ? e.fields.exitCase.toString() : null, evt_drain: str(e) },
      });
    } else {
      if (!shape(l, "RC Split", 1, RC_SPLIT.minAccounts)) continue;
      const e = ev(166);
      event(l, "rc_split", {
        slab_address: a[3],
        actor: a[RC_SPLIT.holderOwner],
        subject: a[RC_SPLIT.holderPfl],
        amount: e ? e.fields.j.toString() : null,
        detail: { rc_cfg: a[0], lp_portfolio: a[4], with_topup: a.length >= RC_SPLIT.minAccounts + 4, evt_split: str(e), evt_topup: str(ev(168)) },
      });
    }
  }
  // Launcher v10 listing decisions: Op 3 Activate lists a market, Op 7 Unverify / Op 9 UnverifyMark take it back. Evidence: the
  // Launcher's own log (EVT_ACTIVATE 93 / EVT_UNVERIFY 98) in that instruction's frame; instruction only when the tx has no logs.
  for (const l of locs) {
    if (!programs.launcher?.has(l.ix.programId) || l.ix.data.length < 1 || outOfScope.has(l.ix)) continue;
    const op = l.ix.data[0];
    const a = l.ix.accounts;
    if (op !== LAUNCHER_OP.Activate && op !== LAUNCHER_OP.Unverify && op !== LAUNCHER_OP.UnverifyMark) continue;
    const name = op === LAUNCHER_OP.Activate ? "Activate" : op === LAUNCHER_OP.Unverify ? "Unverify" : "UnverifyMark";
    if (!shape(l, name, 1, op === LAUNCHER_OP.UnverifyMark ? 3 : op === LAUNCHER_OP.Activate ? 5 : 2)) continue;
    const wantTag = op === LAUNCHER_OP.Activate ? 93 : 98;
    const logged = frameEvents(l).some((e) => e.tag === wantTag);
    if (tx.logs !== null && !logged && logsReliable) {
      unresolved(l, name, `Launcher ${name} succeeded but its frame has no EVT_${wantTag === 93 ? "ACTIVATE" : "UNVERIFY"} (${wantTag}) log: listing change not recorded`);
      continue;
    }
    // a plain Unverify names the Launcher record only: the market is the one that record was made for (audit #577)
    const slab = op === LAUNCHER_OP.Activate ? a[2] : op === LAUNCHER_OP.UnverifyMark ? a[2] : ctx?.marketOfLauncherRecord?.(a[1]) ?? null;
    if (!slab) {
      // the event itself happened (as before): it stays, without a market; only the status change, which needs the market, is not recorded
      unresolved(l, name, "the market of this Launcher record is not known to the recorder: listing change not recorded");
      event(l, op === LAUNCHER_OP.Activate ? "market_activated" : "market_unverified", { actor: tx.feePayer, subject: a[1], detail: { launcher_record: a[1], op: name, evidence: logged ? "log" : "ix" } });
      continue;
    }
    const status = op === LAUNCHER_OP.Activate ? "active" : "unverified";
    out.marketStatus.push({ slab_address: slab, record: a[1], status, signature: tx.signature, slot: tx.slot, evidence: logged ? "log" : "ix" });
    event(l, status === "active" ? "market_activated" : "market_unverified", {
      slab_address: slab,
      actor: tx.feePayer,
      subject: a[1],
      detail: { launcher_record: a[1], op: name, evidence: logged ? "log" : "ix", ...(op === LAUNCHER_OP.Activate ? { adapter_cfg: a[3] } : {}) },
    });
  }
  if (programs.vault) {
    for (const l of locs) {
      if (programs.vault.has(l.ix.programId) && l.ix.data.length >= 1 && !outOfScope.has(l.ix)) decodeVault(l);
    }
  }
  if (!foreignOnlyTx) {
    for (const l of locs) {
      if (programs.insurance?.has(l.ix.programId) && l.ix.data.length >= 1 && !insOps.has(l.ix.data[0]) && !outOfScope.has(l.ix)) unknownInstruction(l, "insurance", l.ix.data[0]);
    }
    decodeRelay();
    decodeCompanions();
  }

  // A fill / liquidation the decoder could not prove leaves a marker so the position can be reconciled from account state later
  // (the v2.2 `events_unknown` idea): unknown is never recorded as "no fill".
  // Multi-market instructions can produce several unresolved_fill markers for one (ix_index, inner_index): disambiguate inner_index so none collide on the lean_events PK.
  const usedUnresolved = new Set<string>();
  let unresolvedSeq = 0;
  for (const u of out.unresolved) {
    if (u.rowWritten || !FILL_LIKE_OPS.has(u.op)) continue;
    // which portfolios / market the unproven instruction moved, by account position (Trade [dex, market, pflL, ownerL, pflS, ..], Liquidate [dex, market, victim, .., liqPfl @7],
    // TradeWithMatcher [dex, taker, takerOwner, lpPfl, matcher, ctx, markets..]); a position of one of them can no longer be read from fills
    const x = locs.find((y) => y.ixIndex === u.ixIndex && y.innerIndex === u.innerIndex);
    const ac = x?.ix.accounts ?? [];
    const scope = u.scope ? { slab: u.scope.slab, pfl: u.scope.portfolios } : u.op === "Trade" ? { slab: ac[1], pfl: [ac[2], ac[4]] } : u.op === "Liquidate" ? { slab: ac[1], pfl: [ac[2], ac[7]] } : { slab: null, pfl: [ac[1], ac[3]] };
    const pfl = scope.pfl.filter((p): p is string => !!p);
    let inner = u.innerIndex;
    while (usedUnresolved.has(`${u.ixIndex}:${inner}`)) inner = 3 * FILL_INNER_BASE + unresolvedSeq++;
    usedUnresolved.add(`${u.ixIndex}:${inner}`);
    out.events.push({
      signature: tx.signature,
      ix_index: u.ixIndex,
      inner_index: inner,
      kind: "unresolved_fill",
      slab_address: scope.slab ?? null,
      actor: null,
      subject: null,
      amount: null,
      detail: { op: u.op, reason: u.reason, ...(pfl.length ? { portfolios: pfl } : {}), ...(u.unknown ? { unknown: u.unknown } : {}), ...(u.proven ? { proven: u.proven } : {}) },
      slot: tx.slot,
      block_time: blockTime,
    });
  }
  return out;
}

/** rewrite-v1: the markets whose `rewardAccrued` this Core instruction may move by a fee (trades: the traded markets only) */
function rwFeeMarkets(ix: LeanIx): string[] {
  const d = ix.data, a = ix.accounts, op = d[0];
  if (op === RW_OP.Trade || op === RW_OP.TradeWithMatcher) {
    const first = op === RW_OP.Trade ? 5 : 7;
    return a.slice(first).filter((_, i) => d.length >= 1 + 18 * (i + 1) && u64(d, 1 + 18 * i + 2) > 0n);
  }
  if (op === RW_OP.ClaimReward) return a.slice(1, 2);
  return (Object.values(RW_OP) as number[]).includes(op) ? [] : [...a]; // an unknown op may do anything
}

const FILL_LIKE_OPS: ReadonlySet<string> = new Set(["TradeWithMatcher", "Trade", "Liquidate"]);
