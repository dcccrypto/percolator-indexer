// txsample.mjs <outdir> <sig...> : refetch sigs live (jsonParsed) and compare the fields the indexer reads with the recorded corpus.
import { readFileSync, writeFileSync } from "node:fs";
const [OUT, ...SIGS] = process.argv.slice(2);
const TXDIR = `${process.env.HOME}/agent-worker/reports/idx-trader-netpos-vs-chain-20261122/corpus/txs`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const pick = (t) => JSON.stringify({ slot: t.slot, blockTime: t.blockTime, err: t.meta?.err ?? null, logs: t.meta?.logMessages, inner: t.meta?.innerInstructions, ret: t.meta?.returnData ?? null, ix: t.transaction.message.instructions });
const res = []; let calls = 0;
for (const s of SIGS) {
  let live = null;
  for (let a = 0; a < 6 && !live; a++) {
    calls++;
    try {
      const r = await fetch("https://api.devnet.solana.com", { signal: AbortSignal.timeout(30000), method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "getTransaction", params: [s, { encoding: "jsonParsed", maxSupportedTransactionVersion: 0, commitment: "confirmed" }] }) });
      if (r.status === 200) { const j = await r.json(); live = j.result ?? null; if (live) break; }
    } catch {}
    await sleep(7000 * (a + 1));
  }
  const rec = JSON.parse(readFileSync(`${TXDIR}/${s}.json`, "utf8"));
  res.push({ sig: s, fetched: !!live, same: live ? pick(live) === pick(rec) : null });
  console.log(JSON.stringify(res.at(-1)));
  await sleep(4000);
}
writeFileSync(`${OUT}/live-txsample.json`, JSON.stringify({ at: new Date().toISOString(), calls, res }, null, 1));
process.exit(0);
