/**
 * Shared loader of the committed e2e capture (tests/fixtures/lean/m1-local): the transactions of the GREEN local Lean e2e
 * (~/leanmig/e2e/e2e-local.sh: percolator-lean d8dee78 + lean-svm 4adb202, surfpool 1.10), each with the exact pre/post account
 * data surfpool's `surfnet_getTransactionProfile` returned, plus the e2e's own journey rows (the independent oracle).
 */
import fs from "node:fs";
import path from "node:path";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { leanTxFromParsed, stateReaderFromBase64 } from "../../src/lean/tx.js";
import type { LeanDecoded, LeanPrograms } from "../../src/lean/types.js";

const DIR = path.join(__dirname, "../fixtures/lean/m1-local");

export interface FixtureTx {
  signature: string;
  slot: number;
  blockTime: number;
  tx: any;
  accountStates: Record<string, { pre?: { data: string } | null; post?: { data: string } | null }>;
}
export interface JourneyRow {
  id: string;
  user?: string;
  what: string;
  ok: boolean;
  sig: string | null;
  code: number | null;
  before?: { sol: string; usdc: string };
  after?: { sol: string; usdc: string };
  dUsdc?: string;
  info?: any;
}

export const manifest = JSON.parse(fs.readFileSync(path.join(DIR, "manifest.json"), "utf8"));
export const txs: FixtureTx[] = fs
  .readFileSync(path.join(DIR, "txs.jsonl"), "utf8")
  .trim()
  .split("\n")
  .map((l) => JSON.parse(l));
export const journey: JourneyRow[] = fs
  .readFileSync(path.join(DIR, "journey.jsonl"), "utf8")
  .trim()
  .split("\n")
  .map((l) => JSON.parse(l));
export const bySig = new Map(txs.map((t) => [t.signature, t]));

export const programs: LeanPrograms = {
  core: new Set([manifest.programs.core]),
  vault: new Set([manifest.programs.vault]),
  insurance: new Set([manifest.programs.insurance]),
  reward: new Set([manifest.programs.reward]),
};

export function decodeFixture(t: FixtureTx, p: LeanPrograms = programs): LeanDecoded {
  return decodeLeanTransaction(leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime }), p, stateReaderFromBase64(t.accountStates));
}
