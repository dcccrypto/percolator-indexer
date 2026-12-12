// plan.mjs : tile each lot>0 market's recorded history into newest-100 backfill windows (cutoff = newest tx of the window).
// Prints "<name> <market> <cutoffSig> <txsInWindow>" lines.
import { readFileSync, readdirSync } from "node:fs";
const TXDIR = `${process.env.HOME}/agent-worker/reports/idx-trader-netpos-vs-chain-20261122/corpus/txs`;
const MK = process.argv.slice(2);
const TX = new Map();
for (const f of readdirSync(TXDIR)) {
  if (!f.endsWith(".json") || f.startsWith("_")) continue;
  const t = JSON.parse(readFileSync(`${TXDIR}/${f}`, "utf8"));
  if (!t?.transaction) continue;
  const keys = [...(t.transaction.message.accountKeys ?? []).map((k) => (typeof k === "string" ? k : k.pubkey)), ...(t.meta?.loadedAddresses?.writable ?? []), ...(t.meta?.loadedAddresses?.readonly ?? [])];
  TX.set(f.slice(0, -5), { slot: t.slot, keys });
}
const chrono = [...TX.keys()].sort((a, b) => TX.get(a).slot - TX.get(b).slot || a.localeCompare(b));
for (const m of MK) {
  const L = chrono.filter((s) => TX.get(s).keys.includes(m));
  let w = 0;
  for (let hi = L.length - 1; hi >= 0; hi -= 100) console.log(`${m.slice(0, 4)}w${w++} ${m} ${L[hi]} ${Math.min(100, hi + 1)}`);
}
