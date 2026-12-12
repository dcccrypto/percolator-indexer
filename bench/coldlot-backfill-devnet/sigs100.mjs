// sigs100.mjs <outdir> : live devnet, the exact window a startup backfill would fetch TODAY for each lot market
// (getSignaturesForAddress limit 100, newest first), and how many of those are fill-corpus txs.
import { readdirSync, writeFileSync } from "node:fs";
const OUT = process.argv[2];
const MK = ["A8XsQeovaevpHLgkWQx3Yg2Q3DuCfjiRvmtagmr53kew", "GtUe5hYy8scuMsp2cmXt7WfCfqKVgTJ8RjuTyvz3MB8B", "6fonYScxUpeN8782wm1DQMPJVZj5vUGXnKg75GTRSBUF", "6YppKdUiMmQSie7DrpJgQ9ofmCxvEhanKoRw6e9Yzh4T", "7f52gFQcdhGBorp1DmuThCQ1wiPVMozEW7mTVq37ULbj"];
const TXDIR = `${process.env.HOME}/agent-worker/reports/idx-trader-netpos-vs-chain-20261122/corpus/txs`;
const corpus = new Set(readdirSync(TXDIR).filter((f) => f.endsWith(".json") && !f.startsWith("_")).map((f) => f.slice(0, -5)));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const calls = {};
async function rpc(method, params) {
  for (let a = 0; a < 8; a++) {
    calls[method] = (calls[method] ?? 0) + 1;
    try {
      const r = await fetch("https://api.devnet.solana.com", { signal: AbortSignal.timeout(30000), method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) });
      if (r.status !== 200) { calls[`${method}:${r.status}`] = (calls[`${method}:${r.status}`] ?? 0) + 1; await sleep(5000 * (a + 1)); continue; }
      const j = await r.json();
      if (j.error) { calls[`${method}:err`] = (calls[`${method}:err`] ?? 0) + 1; await sleep(5000); continue; }
      return j.result;
    } catch { calls[`${method}:timeout`] = (calls[`${method}:timeout`] ?? 0) + 1; await sleep(5000); }
  }
  return null;
}
const out = [];
for (const m of MK) {
  const page = await rpc("getSignaturesForAddress", [m, { limit: 100, commitment: "confirmed" }]);
  if (!page) { out.push({ market: m, error: "unavailable" }); continue; }
  const inCorpus = page.filter((s) => corpus.has(s.signature)).length;
  out.push({ market: m, n: page.length, inCorpus, newestSlot: page[0]?.slot, oldestSlot: page.at(-1)?.slot, failedTxs: page.filter((s) => s.err).length });
  console.log(JSON.stringify(out.at(-1)));
  await sleep(2000);
}
writeFileSync(`${OUT}/live-sigs100.json`, JSON.stringify({ at: new Date().toISOString(), calls, out }, null, 1));
console.log(JSON.stringify(calls));
process.exit(0);
