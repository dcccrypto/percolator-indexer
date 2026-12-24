/** CPU-bound catch-up speed: decode + record recorded transactions (the classic journey, signatures made unique) into a file database, with the chain answering instantly.
 *  NETWORK=devnet PROGRAM_ID=<any base58> tsx bench/data-path/ingest-rate.ts [count=3000]
 *  Prints transactions per second; "batched" = one database transaction per decoded transaction (absent in the old code). */
import fs from "node:fs";
import path from "node:path";
import { programsFromJson } from "../../src/lean/ingest.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { recordLeanTransaction } from "../../src/services/leanRecorder.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";

const N = Number(process.argv[2] ?? 3000);
const root = new URL("../..", import.meta.url).pathname, dir = path.join(root, "tests/fixtures/lean/journey");
const manifest = JSON.parse(fs.readFileSync(path.join(dir, "manifest.json"), "utf8"));
const programs = programsFromJson(manifest.programs);
const txs: any[] = fs.readFileSync(path.join(dir, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l)).filter((t) => !t.tx.meta.err);
const file = `/tmp/dp-ingest-${process.pid}.sqlite`;
for (const batched of [false, true]) {
  const store = new LocalLeanStore(file + (batched ? "b" : "a")); const deps = store.deps() as ReturnType<LocalLeanStore["deps"]> & { transaction?: <T>(f: () => Promise<T>) => Promise<T> };
  const t0 = performance.now();
  for (let i = 0; i < N; i++) {
    const t = txs[i % txs.length], sig = `${t.signature.slice(0, 70)}${String(i).padStart(18, "0")}`;
    const run = async () => { await recordLeanTransaction(leanTxFromParsed(sig, { ...t.tx, slot: t.slot + i, blockTime: t.blockTime + i }), programs, () => undefined, deps); store.markSeen(sig, t.slot + i); };
    if (batched && deps.transaction) await deps.transaction(run); else await run();
  }
  const s = (performance.now() - t0) / 1000;
  console.log(JSON.stringify({ batched: batched && !!deps.transaction, available: !!deps.transaction, tx: N, seconds: +s.toFixed(2), txPerSec: Math.round(N / s), counts: store.counts() }));
  for (const x of ["", "-wal", "-shm"]) fs.rmSync(file + (batched ? "b" : "a") + x, { force: true });
}
process.exit(0);
