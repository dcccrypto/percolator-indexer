/**
 * Decoder for the Lean COMPANION programs' structured `sol_log_64_` events (reward module tags 41-44, insurance module tags
 * 51-57, PercolatorVault tags 65-66, RiskController v8 and LongTailVault v6, whose tag numbers overlap: every table is scoped to the emitting program). A tag the
 * emitting program's table does not know is returned as `UNKNOWN` (never dropped). The Core, the adapter and the matchers emit none (percolator-lean ARCHITECTURE.md §2).
 *
 * SOURCE: aeyakovenko/percolator-cli @ e522b980 `src/lean/events.ts` (Apache-2.0, (c) Anatoly Yakovenko), reduced to string
 * program ids (no web3.js) and given the program filter as a required argument. Line format and tag table are his: runtime
 * `Program log: 0x29, 0x6, 0x62901fd4, 0x0, 0x4a4` = five lower-case 0x-prefixed u64s (Agave `SyscallLogU64`); the first is the
 * tag. A log line carries no program id, so the emitting program is the top of the `invoke [n]` / `success` / `failed` stack,
 * and only the configured companion program ids are accepted (any other program can print five hex words).
 */
interface TagSpec {
  name: string;
  fields: readonly [string, string, string, string];
}
const z = "_zero";
type TagTable = Readonly<Record<number, TagSpec>>;
const generic: TagSpec["fields"] = ["arg1", "arg2", "arg3", "arg4"];

/** Which companion module a configured program id is. A tag table is only valid for the module that emitted the line. */
export type CompanionModule = "vault" | "reward" | "insurance" | "riskController" | "longTailVault" | "launcher" | "feedRelay" | "core";

const REWARD: TagTable = {
  41: { name: "EVT_EPOCH_START", fields: ["epochId", "quotePot", "virtBids", "endSlot"] },
  42: { name: "EVT_SUBMIT_BID", fields: ["epochId", "received", "receiptAmount", "totalBids"] },
  43: { name: "EVT_SETTLE_EPOCH", fields: ["epochId", "quotePaid", "totalBids", "nextRateE6"] },
  44: { name: "EVT_CLAIM_QUOTE", fields: ["epochId", "bidAmount", "payout", "claimedQuote"] },
};
const INSURANCE: TagTable = {
  51: { name: "EVT_INS_INIT", fields: ["cooldownSlots", "bump", z, z] },
  52: { name: "EVT_INS_DEPOSIT", fields: ["amount", "minted", "totalShares", "nav"] },
  53: { name: "EVT_INS_WITHDRAW", fields: ["burnShares", "payout", "totalShares", "insurance"] },
  54: { name: "EVT_INS_CLOSE", fields: ["lamports", z, z, z] },
  55: { name: "EVT_INS_REQ_WITHDRAW", fields: ["shares", "unlockSlot", "capPayout", "slot"] },
  56: { name: "EVT_INS_CANCEL_WITHDRAW", fields: ["slot", z, z, z] },
  57: { name: "EVT_INS_FORFEIT", fields: ["shares", "totalShares", "slot", z] },
};
// PercolatorVault (Vault/Impl/VaultDsl.lean / VaultQueue.lean event tuples; the vault logged nothing before the repin)
const VAULT: TagTable = {
  65: { name: "EVT_PV_REQ_WITHDRAW", fields: ["shares", "unlockSlot", "capPayout", "slot"] },
  66: { name: "EVT_PV_CANCEL_WITHDRAW", fields: ["shares", "totalPendingShares", "slot", z] },
};
// RiskController v8 (percolator-lean Companions/RiskController.lean :125-135; field meanings from the comments there).
// 152 EVT_FILL is logged with two different argument layouts in the Lean source (:1721 / :2162), so its fields are generic.
const RISK_CONTROLLER: TagTable = {
  152: { name: "EVT_FILL", fields: generic },
  157: { name: "EVT_SYNC", fields: ["recBefore", "recAfter", "rcLong", "rcShort"] },
  161: { name: "EVT_ROUTE", fields: ["exitCase", "qty", "lpOppositeCap", "takerRawBurn"] },
  165: { name: "EVT_RXINIT", fields: ["side", z, z, z] },
  166: { name: "EVT_SPLIT", fields: ["j", "q", "c", "holderRawBurn"] },
  167: { name: "EVT_DRAIN", fields: ["landed", "qty", "exitCase", "side"] },
  168: { name: "EVT_TOPUP", fields: ["atomsDeposited", "side", "rxHeld", z] },
};
// LongTailVault v6 (Companions/LongTailVault.lean :107-114; the tag NAMES are the Lean constants, the argument NAMES are
// generic except where the Lean log64 call site makes the first word unambiguous). client/ltv.ts lists no event tags.
const LONG_TAIL_VAULT: TagTable = {
  161: { name: "EVT_INIT", fields: ["slot", "cooldownSlots", "floorBps", "minJunior"] },
  162: { name: "EVT_DEP_SR", fields: ["amount", "arg2", "arg3", "arg4"] },
  163: { name: "EVT_DEP_JR", fields: ["amount", "arg2", "arg3", "arg4"] },
  164: { name: "EVT_REQ", fields: ["shares", "arg2", "arg3", "arg4"] },
  165: { name: "EVT_REDEEM", fields: ["shares", "arg2", "arg3", "arg4"] },
  166: { name: "EVT_JR_WD", fields: ["amount", "arg2", "arg3", "arg4"] },
  167: { name: "EVT_CANCEL", fields: ["arg1", z, z, z] },
  168: { name: "EVT_ROOT", fields: ["slot", z, z, z] },
};
// Launcher v10 (Companions/Launcher.lean :55-63 tag constants; argument meaning from the log64 call sites: LaunchMarket :2031,
// Distribute :2130-2131, Activate :2423, BindVault :2486, Register :2543, Retire :2564, Unverify :2605-2646, Refresh :2681).
// EVT_UNVERIFY arg2: a feed index (Op 7), or 252 (market no longer bound), 253 / 254 (mark path: oracle unreadable / spot deviates),
// 255 (mark path: market not live; arg3 = market status).
const LAUNCHER: TagTable = {
  91: { name: "EVT_LAUNCH", fields: ["marketId", "protocolBps", "tradeFeeBps", "marketCount"] },
  92: { name: "EVT_DISTRIBUTE", fields: ["protocolAmt", "bufferAmt", "creatorAmt", "distributions"] },
  93: { name: "EVT_ACTIVATE", fields: ["marketId", z, z, z] },
  94: { name: "EVT_BIND_VAULT", fields: ["marketId", z, z, z] },
  95: { name: "EVT_LP_SHARE", fields: ["lpAmt", "heldAfter", "toProtocolAmt", "distributions"] },
  96: { name: "EVT_REGISTER", fields: ["count", "feedType", z, z] },
  97: { name: "EVT_RETIRE", fields: ["idx", z, z, z] },
  98: { name: "EVT_UNVERIFY", fields: ["marketId", "arg2", "arg3", "arg4"] },
  99: { name: "EVT_REFRESH", fields: ["idx", z, z, z] },
};
// FeedRelay v3 (Companions/FeedRelay.lean :66-69, :101-103; log64 call sites :2694 InitRelay, :2732 Push, :2749 SetHalt, :2903 / :2989 Hold,
// :2998 Crank, :3052-3059 Root, :3124 Register, :3143 Retire). Argument names are generic where the meaning depends on the instruction:
//  122 EVT_HALT   SetHalt [halted 0/1, 0, 0, 0]; InitRelay logs [0, mode, 0, 0]. The emitting instruction (data[0]) tells them apart.
//  123 EVT_CRANK  [newPrice, fundSign, fundE6, crankCount] (a crank that landed: Core UpdateOracle was CPI'd)
//  127 EVT_HOLD   live hold [target, dt, need, fundE6] (target > 0); market not ACTIVE (holdNotActive) [0, 0, 0, marketStatus]
const FEED_RELAY: TagTable = {
  121: { name: "EVT_PUSH", fields: ["price", "conf", "slot", "count"] },
  122: { name: "EVT_HALT", fields: generic },
  123: { name: "EVT_CRANK", fields: ["newPrice", "fundSign", "fundE6", "crankCount"] },
  124: { name: "EVT_ROOT", fields: ["bump", "flag", z, z] },
  125: { name: "EVT_REGISTER", fields: ["count", "feedType", z, z] },
  126: { name: "EVT_RETIRE", fields: ["idx", z, z, z] },
  127: { name: "EVT_HOLD", fields: generic },
};
// The rewritten Core logs one line per operation (`event :=` in Percolator/Core/Impl): the tag is the op number; the words differ per op
// (6/7/8/9/21/24/25 [amount]; 2 [slot, marketId]; 13 [slot, units]; 16 [slot, gains]; 17 [slot, gain]; 14 [slot, lastOracleSlot]). Trades, liquidations,
// takeovers and refreshes log nothing.
export const SOL_LOG64_TABLES: Readonly<Record<CompanionModule, TagTable>> = {
  core: {},
  vault: VAULT,
  reward: REWARD,
  insurance: INSURANCE,
  riskController: RISK_CONTROLLER,
  longTailVault: LONG_TAIL_VAULT,
  launcher: LAUNCHER,
  feedRelay: FEED_RELAY,
};

/** rewrite-v1: module events whose words differ, and the ones that are new (Insurance/Impl/InitPool.lean, Close.lean; Reward/Impl/InitReward.lean) */
const REWRITE_OVERRIDES: Partial<Record<CompanionModule, TagTable>> = {
  insurance: { 51: { name: "EVT_INS_INIT", fields: ["cooldownSlots", "withdrawDelaySlots", "kind", z] }, 54: { name: "EVT_INS_CLOSE", fields: ["slot", z, z, z] } },
  reward: { 40: { name: "EVT_INIT_REWARD", fields: ["slot", z, z, z] } },
  // RiskController v9: the receivers are gone (165-168); 161 reports a covered exit, 169 a withdrawal after the market closed
  riskController: { 161: { name: "EVT_ROUTE", fields: ["coveredExit", "qty", "worth", "unitsGivenUp"] }, 169: { name: "EVT_LP_WITHDRAW_CLOSED", fields: ["amount", z, z, z] },
    // PoolOrders.lean: a FastFill, its last line
    170: { name: "EVT_ORDER", fields: ["orderNumber", "price", "qty", "coveredExit"] },
    // one seat that op 22 or 23 closed: how = 1 against the pool, 2 by Core Op 12 (price 0), 3 against another seat; qty in contracts; the first 8 bytes of its portfolio's address
    172: { name: "EVT_UNDER", fields: ["how", "price", "qty", "portfolio"] } },
};

export const UNKNOWN_EVENT = "UNKNOWN";

export interface SolLog64Event {
  tag: number;
  name: string;
  fields: Record<string, bigint>;
  /** the program that was executing when the line was logged */
  program: string;
  /** the companion module whose tag table decoded the line */
  module: CompanionModule;
  /** index of the line in `logs` */
  logIndex: number;
  /** 0-based count of `invoke [n]` lines before this one: the position of the emitting frame in the transaction's pre-order
   *  instruction list (top-level ix, then its CPIs in execution order, then the next top-level ix, ...) */
  invokeSeq: number;
}

const LINE = /^Program log: (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16})$/;
const INVOKE = /^Program ([1-9A-HJ-NP-Za-km-z]{32,44}) invoke \[(\d+)\]$/;
const EXIT = /^Program ([1-9A-HJ-NP-Za-km-z]{32,44}) (?:success$|failed)/;

/** Decode the companion events of `programs` from a transaction's logs. Never throws; a tag not in the table is `UNKNOWN` with its four raw words. */
export function decodeCompanionLog64(logs: readonly string[] | null | undefined, programs: ReadonlyMap<string, CompanionModule>, coreRules?: string): SolLog64Event[] {
  const out: SolLog64Event[] = [];
  if (!Array.isArray(logs) || programs.size === 0) return out;
  const stack: string[] = [];
  // pre-order position of each open frame: a log line belongs to the frame on top of the stack, NOT to the most recently invoked one
  // (after a CPI returns, the parent logs again: the last `invoke` line is then a finished child)
  const seqs: number[] = [];
  let invokes = 0;
  for (let i = 0; i < logs.length; i++) {
    const line = logs[i];
    if (typeof line !== "string") continue;
    // written by the validator itself (a program's text begins with "Program log: "). Up to it no line is missing; behind it a shorter line can still stand, and whose it is nobody knows
    if (line === "Log truncated") break;
    const inv = INVOKE.exec(line);
    if (inv) {
      invokes++;
      const depth = Number(inv[2]);
      if (depth >= 1 && depth <= 64) {
        stack.length = Math.min(stack.length, depth - 1);
        seqs.length = stack.length;
        stack.push(inv[1]);
        seqs.push(invokes - 1);
      }
      continue;
    }
    const ex = EXIT.exec(line);
    if (ex) {
      const at = stack.lastIndexOf(ex[1]);
      if (at >= 0) {
        stack.length = at;
        seqs.length = at;
      }
      continue;
    }
    const m = LINE.exec(line);
    if (!m) continue;
    const program = stack.length ? stack[stack.length - 1] : null;
    const module = program ? programs.get(program) : undefined;
    if (!program || !module) continue;
    const w = [BigInt(m[1]), BigInt(m[2]), BigInt(m[3]), BigInt(m[4]), BigInt(m[5])];
    if (w[0] > 0xffffn) continue; // not a tag: every program's tags are small constants
    const spec = (coreRules === "rewrite-v1" ? REWRITE_OVERRIDES[module]?.[Number(w[0])] : undefined) ?? SOL_LOG64_TABLES[module][Number(w[0])] ?? { name: UNKNOWN_EVENT, fields: generic };
    const fields: Record<string, bigint> = {};
    spec.fields.forEach((f, j) => {
      if (f !== z) fields[f] = w[j + 1];
    });
    out.push({ tag: Number(w[0]), name: spec.name, fields, program, module, logIndex: i, invokeSeq: seqs[seqs.length - 1] });
  }
  return out;
}

/** The two argument layouts RiskController v8 logs under tag 152 EVT_FILL (RiskController.lean :1721/:1739 and :2162). A successful
 *  RC Op 1 Trade logs the GATE form first (inside `postFillGate`) and the FILL form last (end of `handleTrade`). */
export interface RcFillLogs {
  /** layout B `[qty, px, utilFeeBps, takerBuys 0/1]`: the executed fill (RiskController.lean :2162) */
  fill: { qty: bigint; px: bigint; utilFeeBps: bigint; takerBuys: boolean } | null;
  /** layout A `[wAfter (or 0), nCap (or the pre-fill LP w), rcLong, rcShort]` (:1721, :1739): the post-fill gate summary */
  gate: { wAfter: bigint; nCap: bigint; rcLong: bigint; rcShort: bigint } | null;
}
/** Split the EVT_FILL lines of ONE RC frame into the gate and the fill layout (the last line is the fill; its 4th word is 0/1). */
export function classifyRcFill(frameFills: readonly SolLog64Event[]): RcFillLogs {
  const out: RcFillLogs = { fill: null, gate: null };
  const f = frameFills.filter((e) => e.tag === 152);
  if (f.length === 0) return out;
  const w = (e: SolLog64Event) => [e.fields.arg1, e.fields.arg2, e.fields.arg3, e.fields.arg4];
  const last = w(f[f.length - 1]);
  if (f.length >= 2 && (last[3] === 0n || last[3] === 1n)) {
    out.fill = { qty: last[0], px: last[1], utilFeeBps: last[2], takerBuys: last[3] === 1n };
    const g = w(f[f.length - 2]);
    out.gate = { wAfter: g[0], nCap: g[1], rcLong: g[2], rcShort: g[3] };
  } else if (f.length === 1) {
    // a lone line cannot be told apart by position; it is the gate form unless it was the only line of a fill, which never
    // happens on a successful Trade (the gate always logs first): report it as the gate, never as a fill.
    const g = last;
    out.gate = { wAfter: g[0], nCap: g[1], rcLong: g[2], rcShort: g[3] };
  }
  return out;
}
