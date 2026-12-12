// live.mjs <wt> <outdir> : the ONLY live devnet reads of this job (public api.devnet.solana.com, read-only).
//  1. getMultipleAccounts of the 7 fill markets (live bytes + lot_exp via the vendored SDK lotExpOfMarketV22)
//  2. getSignaturesForAddress full history (paged, 1000/page) of each market
//  3. getTransaction(jsonParsed) of a sample of corpus fill sigs, compared with the recorded corpus JSON
import { readFileSync, writeFileSync, readdirSync } from "node:fs";
import { createRequire } from "node:module";
const [WT, OUT] = process.argv.slice(2);
const req = createRequire(`${WT}/package.json`);
const sdk = await import(req.resolve("@percolatorct/sdk"));
const URL_ = "https://api.devnet.solana.com";
const WRAPPER = sdk.PROGRAM_IDS_DEVNET_V22.percolator;
const MK = ["A8XsQeovaevpHLgkWQx3Yg2Q3DuCfjiRvmtagmr53kew", "GtUe5hYy8scuMsp2cmXt7WfCfqKVgTJ8RjuTyvz3MB8B", "6fonYScxUpeN8782wm1DQMPJVZj5vUGXnKg75GTRSBUF",
  "6YppKdUiMmQSie7DrpJgQ9ofmCxvEhanKoRw6e9Yzh4T", "7f52gFQcdhGBorp1DmuThCQ1wiPVMozEW7mTVq37ULbj", "AXyQMrAENwUvaHRJkXHekF6T6VsyfYP2A3BpNjA6uvsJ", "BYFuWyuoUGhP1n8wpD8gXH2ciDsegyF1UJCQvBiVx7T5"];
const calls = {};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function rpc(method, params) {
  for (let a = 0; a < 6; a++) {
    calls[method] = (calls[method] ?? 0) + 1;
    let r; try { r = await fetch(URL_, { signal: AbortSignal.timeout(20000), method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) }); } catch (e) { calls[`${method}:timeout`] = (calls[`${method}:timeout`] ?? 0) + 1; await sleep(3000); continue; }
    if (r.status === 429 || r.status >= 500) { calls[`${method}:${r.status}`] = (calls[`${method}:${r.status}`] ?? 0) + 1; await sleep(4000 * (a + 1)); continue; }
    const j = await r.json();
    if (j.error) throw new Error(`${method}: ${JSON.stringify(j.error)}`);
    return j.result;
  }
  throw new Error(`${method}: retries exhausted`);
}
const acc = await rpc("getMultipleAccounts", [MK, { encoding: "base64", commitment: "confirmed" }]);
const accounts = MK.map((m, i) => {
  const v = acc.value[i]; const data = Buffer.from(v.data[0], "base64");
  let lot0 = null; try { lot0 = sdk.lotExpOfMarketV22(data, 0); } catch (e) { lot0 = `ERR ${e.message}`; }
  return { market: m, owner: v.owner, len: data.length, lot0, b64: v.data[0] };
});
writeFileSync(`${OUT}/live.json`, JSON.stringify({ at: new Date().toISOString(), wrapper: WRAPPER, calls, accounts }, null, 1));
console.log('accounts', JSON.stringify(accounts.map((a) => [a.market.slice(0, 4), a.owner.slice(0, 4), a.len, a.lot0])));
const sigs = {};
for (const m of MK) {
  const all = []; let before;
  for (;;) { const page = await rpc("getSignaturesForAddress", [m, { limit: 1000, before, commitment: "confirmed" }]); all.push(...page); if (page.length < 1000) break; before = page.at(-1).signature; await sleep(1500); }
  sigs[m] = all.map((s) => ({ sig: s.signature, slot: s.slot, err: s.err != null }));
  await sleep(1500);
  console.log('sigs', m.slice(0, 4), all.length, JSON.stringify(calls));
}
writeFileSync(`${OUT}/live.json`, JSON.stringify({ at: new Date().toISOString(), wrapper: WRAPPER, calls, accounts, sigs }, null, 1));
// sample: 3 fill sigs per lot market from the corpus, refetched live and compared with the recorded JSON
const TXDIR = `${process.env.HOME}/agent-worker/reports/idx-trader-netpos-vs-chain-20261122/corpus/txs`;
const corpus = readdirSync(TXDIR).filter((f) => f.endsWith(".json") && !f.startsWith("_")).map((f) => f.slice(0, -5));
const sample = [];
for (const m of MK.slice(0, 5)) {
  const inC = sigs[m].map((s) => s.sig).filter((s) => corpus.includes(s));
  for (const s of [inC[0]].filter(Boolean)) sample.push(s);
}
const sampleOut = [];
for (const s of [...new Set(sample)]) {
  await sleep(3000);
  const live = await rpc("getTransaction", [s, { encoding: "jsonParsed", maxSupportedTransactionVersion: 0, commitment: "confirmed" }]);
  const rec = JSON.parse(readFileSync(`${TXDIR}/${s}.json`, "utf8"));
  const pick = (t) => JSON.stringify({ slot: t.slot, blockTime: t.blockTime, err: t.meta?.err ?? null, logs: t.meta?.logMessages, inner: t.meta?.innerInstructions, ret: t.meta?.returnData ?? null, ix: t.transaction.message.instructions });
  console.log('tx', s.slice(0, 8), JSON.stringify(calls));
  sampleOut.push({ sig: s, same: live ? pick(live) === pick(rec) : null });
}
writeFileSync(`${OUT}/live.json`, JSON.stringify({ at: new Date().toISOString(), wrapper: WRAPPER, calls, accounts, sigs, sampleOut }, null, 1));
console.log(JSON.stringify({ wrapper: WRAPPER, calls, lots: accounts.map((a) => [a.market.slice(0, 4), a.owner.slice(0, 4), a.len, a.lot0]), sigCounts: Object.fromEntries(Object.entries(sigs).map(([k, v]) => [k.slice(0, 4), v.length])), sameSample: sampleOut.filter((x) => x.same).length + "/" + sampleOut.length }));
process.exit(0);
