/**
 * Synthetic Lean transactions for the companion-program decoder tests: no chain, no fixture file. A transaction is described as
 * a pre-order list of instructions with their CPI depth; the log text (invoke / success lines) is generated from it, with extra
 * program-log lines attached to an instruction by its position in that list.
 */
import type { LeanIx, LeanPrograms, LeanTopIx, LeanTx, TokenDelta } from "../../src/lean/types.js";

// valid base58 (no 0, O, I, l) so the log parser accepts them as program ids
export const CORE = "Core".padEnd(43, "1");
export const RC = "RiskCtrQ".padEnd(43, "1");
export const LTV = "LongTaiVaut".padEnd(43, "1");
export const LAUNCHER = "Launcher".padEnd(43, "1");
export const RELAY = "FeedRelay".padEnd(43, "1");
export const SYS = "11111111111111111111111111111111";
export const key = (s: string) => s.padEnd(43, "2");

export const programs: LeanPrograms = {
  core: new Set([CORE]),
  riskController: new Set([RC]),
  longTailVault: new Set([LTV]),
  launcher: new Set([LAUNCHER]),
  feedRelay: new Set([RELAY]),
};

export const le64 = (v: bigint | number): number[] => {
  let x = BigInt(v);
  const o: number[] = [];
  for (let i = 0; i < 8; i++) {
    o.push(Number(x & 0xffn));
    x >>= 8n;
  }
  return o;
};
export const bytes = (n: number, ...parts: Array<number[]>) => {
  const b = new Uint8Array(n);
  let o = 0;
  for (const p of parts) {
    b.set(p, o);
    o += p.length;
  }
  return b;
};

export interface SynthIx {
  program: string;
  accounts: string[];
  data: Uint8Array;
  /** 1 = top level, 2 = CPI, ... */
  depth: number;
  /** program-log lines this instruction prints (after its invoke line and before its CPIs' lines are not distinguished: they are
   *  printed right after the invoke line) */
  logs?: string[];
  /** a jsonParsed token instruction (no `data`) */
  parsed?: { type: string; info: Record<string, unknown> };
}

export const log64 = (...w: Array<bigint | number>) => `Program log: ${w.map((x) => "0x" + BigInt(x).toString(16)).join(", ")}`;

export function synthTx(
  ixs: SynthIx[],
  o: { signature?: string; feePayer?: string; noLogs?: boolean; failed?: boolean; tokenDeltas?: Array<[string, TokenDelta]>; signers?: string[] } = {},
): LeanTx {
  const instructions: LeanTopIx[] = [];
  for (const x of ixs) {
    const ix: LeanIx = { programId: x.program, accounts: x.accounts, data: x.data, stackHeight: x.depth, ...(x.parsed ? { parsed: x.parsed } : {}) };
    if (x.depth === 1) instructions.push({ ...ix, inner: [] });
    else instructions[instructions.length - 1].inner.push(ix);
  }
  const lines: string[] = [];
  const open: string[] = [];
  for (const x of ixs) {
    while (open.length >= x.depth) lines.push(`Program ${open.pop()} success`);
    lines.push(`Program ${x.program} invoke [${x.depth}]`);
    open.push(x.program);
    for (const l of x.logs ?? []) lines.push(l);
  }
  while (open.length) lines.push(`Program ${open.pop()} success`);
  return {
    signature: o.signature ?? "SynthSig1",
    slot: 100,
    blockTime: 1_800_000_000,
    failed: o.failed ?? false,
    feePayer: o.feePayer ?? key("Payer"),
    signers: o.signers ?? [],
    instructions,
    tokenDeltas: new Map(o.tokenDeltas ?? []),
    logs: o.noLogs ? null : lines,
  };
}

export const coreIx = (op: number, accounts: string[], rest: number[] = [], depth = 1, logs?: string[]): SynthIx => ({ program: CORE, accounts, data: Uint8Array.from([op, ...rest]), depth, logs });
/** Core Op 11 Trade [dex, market, pflL, ownerL, pflS, ownerS] */
export const coreTrade = (mode: number, qty: bigint, px: bigint, a: { dex?: string; market?: string; pflL: string; ownerL: string; pflS: string; ownerS: string }, depth = 1): SynthIx =>
  coreIx(11, [a.dex ?? key("Dex"), a.market ?? key("Mkt"), a.pflL, a.ownerL, a.pflS, a.ownerS], [mode, ...le64(qty), ...le64(px)], depth);

/** A 464-byte Core Market account (just the fields the decoder reads). */
export function marketBytes(o: { rewardAccrued?: bigint; tradeFeeBps?: bigint; markPrice?: bigint; marketId?: bigint }): Uint8Array {
  const b = new Uint8Array(464);
  b.set([0x4d, 0x4b, 0x54, 0x50], 0); // MAGIC.MARKET 0x50544b4d little-endian
  b.set(le64(o.marketId ?? 1n), 8);
  b.set(le64(o.markPrice ?? 30_000_000n), 80);
  b.set(le64(o.tradeFeeBps ?? 10n), 152);
  b.set(le64(o.rewardAccrued ?? 0n), 304);
  return b;
}
export const stateOf = (m: Record<string, { pre?: Uint8Array | null; post?: Uint8Array | null }>) => (k: string) => m[k];

export const TOKEN = "TokenProg".padEnd(43, "3");
/** an SPL token `transfer` CPI as `getTransaction(..., jsonParsed)` shows it */
export const splTransfer = (source: string, destination: string, amount: bigint, depth: number): SynthIx => ({
  program: TOKEN, accounts: [], data: new Uint8Array(0), depth, parsed: { type: "transfer", info: { source, destination, amount: amount.toString(), authority: "x" } },
});
