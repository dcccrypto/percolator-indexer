/**
 * Decoder for the Lean COMPANION programs' structured `sol_log_64_` events (reward module tags 41-44, insurance module tags
 * 51-54, RiskController v8 and LongTailVault v6, whose tag numbers overlap: every table is scoped to the emitting program). The Core, the adapter and the matchers emit none (percolator-lean ARCHITECTURE.md §2).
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
export type CompanionModule = "reward" | "insurance" | "riskController" | "longTailVault";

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
};
// RiskController v8 (percolator-lean Companions/RiskController.lean :125-135; field meanings from the comments there).
// 152 EVT_FILL is logged with two different argument layouts in the Lean source (:1721 / :2162), so its fields are generic.
const RISK_CONTROLLER: TagTable = {
  152: { name: "EVT_FILL", fields: generic },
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
export const SOL_LOG64_TABLES: Readonly<Record<CompanionModule, TagTable>> = {
  reward: REWARD,
  insurance: INSURANCE,
  riskController: RISK_CONTROLLER,
  longTailVault: LONG_TAIL_VAULT,
};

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
}

const LINE = /^Program log: (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16})$/;
const INVOKE = /^Program ([1-9A-HJ-NP-Za-km-z]{32,44}) invoke \[(\d+)\]$/;
const EXIT = /^Program ([1-9A-HJ-NP-Za-km-z]{32,44}) (?:success$|failed)/;

/** Decode the known companion events of `programs` from a transaction's logs. Never throws; unknown tags are skipped. */
export function decodeCompanionLog64(logs: readonly string[] | null | undefined, programs: ReadonlyMap<string, CompanionModule>): SolLog64Event[] {
  const out: SolLog64Event[] = [];
  if (!Array.isArray(logs) || programs.size === 0) return out;
  const stack: string[] = [];
  for (let i = 0; i < logs.length; i++) {
    const line = logs[i];
    if (typeof line !== "string") continue;
    const inv = INVOKE.exec(line);
    if (inv) {
      const depth = Number(inv[2]);
      if (depth >= 1 && depth <= 64) {
        stack.length = Math.min(stack.length, depth - 1);
        stack.push(inv[1]);
      }
      continue;
    }
    const ex = EXIT.exec(line);
    if (ex) {
      const at = stack.lastIndexOf(ex[1]);
      if (at >= 0) stack.length = at;
      continue;
    }
    const m = LINE.exec(line);
    if (!m) continue;
    const program = stack.length ? stack[stack.length - 1] : null;
    const module = program ? programs.get(program) : undefined;
    if (!program || !module) continue;
    const w = [BigInt(m[1]), BigInt(m[2]), BigInt(m[3]), BigInt(m[4]), BigInt(m[5])];
    const spec = w[0] <= 0xffffn ? SOL_LOG64_TABLES[module][Number(w[0])] : undefined;
    if (!spec) continue;
    const fields: Record<string, bigint> = {};
    spec.fields.forEach((f, j) => {
      if (f !== z) fields[f] = w[j + 1];
    });
    out.push({ tag: Number(w[0]), name: spec.name, fields, program, module, logIndex: i });
  }
  return out;
}
