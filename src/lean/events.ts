/**
 * Decoder for the Lean COMPANION programs' structured `sol_log_64_` events (reward module tags 41-44, insurance module tags
 * 51-54). The Core, the adapter and the matchers emit none (percolator-lean ARCHITECTURE.md §2).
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
export const SOL_LOG64_EVENTS: Readonly<Record<number, TagSpec>> = {
  41: { name: "EVT_EPOCH_START", fields: ["epochId", "quotePot", "virtBids", "endSlot"] },
  42: { name: "EVT_SUBMIT_BID", fields: ["epochId", "received", "receiptAmount", "totalBids"] },
  43: { name: "EVT_SETTLE_EPOCH", fields: ["epochId", "quotePaid", "totalBids", "nextRateE6"] },
  44: { name: "EVT_CLAIM_QUOTE", fields: ["epochId", "bidAmount", "payout", "claimedQuote"] },
  51: { name: "EVT_INS_INIT", fields: ["cooldownSlots", "bump", z, z] },
  52: { name: "EVT_INS_DEPOSIT", fields: ["amount", "minted", "totalShares", "nav"] },
  53: { name: "EVT_INS_WITHDRAW", fields: ["burnShares", "payout", "totalShares", "insurance"] },
  54: { name: "EVT_INS_CLOSE", fields: ["lamports", z, z, z] },
};

export interface SolLog64Event {
  tag: number;
  name: string;
  fields: Record<string, bigint>;
  /** the program that was executing when the line was logged */
  program: string;
  /** index of the line in `logs` */
  logIndex: number;
}

const LINE = /^Program log: (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16}), (0x[0-9a-f]{1,16})$/;
const INVOKE = /^Program ([1-9A-HJ-NP-Za-km-z]{32,44}) invoke \[(\d+)\]$/;
const EXIT = /^Program ([1-9A-HJ-NP-Za-km-z]{32,44}) (?:success$|failed)/;

/** Decode the known companion events of `programs` from a transaction's logs. Never throws; unknown tags are skipped. */
export function decodeCompanionLog64(logs: readonly string[] | null | undefined, programs: ReadonlySet<string>): SolLog64Event[] {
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
    if (!program || !programs.has(program)) continue;
    const w = [BigInt(m[1]), BigInt(m[2]), BigInt(m[3]), BigInt(m[4]), BigInt(m[5])];
    const spec = w[0] <= 0xffffn ? SOL_LOG64_EVENTS[Number(w[0])] : undefined;
    if (!spec) continue;
    const fields: Record<string, bigint> = {};
    spec.fields.forEach((f, j) => {
      if (f !== z) fields[f] = w[j + 1];
    });
    out.push({ tag: Number(w[0]), name: spec.name, fields, program, logIndex: i });
  }
  return out;
}
