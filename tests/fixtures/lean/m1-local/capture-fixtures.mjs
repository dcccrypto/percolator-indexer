// Capture tx fixtures from a LIVE surfpool after an e2e run: for every signature that touched the Dex or any market
// (plus every signature of the e2e journey) store the jsonParsed getTransaction result AND the exact pre/post account
// data from surfpool's `surfnet_getTransactionProfile` (cheatcode; only exists while the simnet is alive).
// usage: node capture-fixtures.mjs <OUT dir of the e2e run> <rpc url>   -> <OUT>/fixtures/{txs.jsonl,meta.json}
import fs from "node:fs";
import path from "node:path";
const [OUT, RPC] = process.argv.slice(2);
const rpc = async (method, params) => {
  const r = await fetch(RPC, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) });
  const j = await r.json();
  if (j.error) throw new Error(`${method}: ${JSON.stringify(j.error)}`);
  return j.result;
};
const manifest = JSON.parse(fs.readFileSync(path.join(OUT, "manifest.json"), "utf8"));
const rows = fs.readFileSync(path.join(OUT, "journey/rows.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));
// every account address named in the deploy manifest (dex, markets, ...): collect all base58-looking strings
const addrs = new Set();
(function walk(o) { if (typeof o === "string") { if (/^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(o)) addrs.add(o); } else if (o && typeof o === "object") Object.values(o).forEach(walk); })(manifest);
const sigs = new Map(); // sig -> slot
for (const a of addrs) {
  let before;
  for (;;) {
    const page = await rpc("getSignaturesForAddress", [a, { limit: 1000, ...(before ? { before } : {}) }]);
    for (const s of page) sigs.set(s.signature, s.slot);
    if (page.length < 1000) break;
    before = page[page.length - 1].signature;
  }
}
for (const r of rows) if (r.sig) sigs.set(r.sig, sigs.get(r.sig) ?? null);
const outDir = path.join(OUT, "fixtures"); fs.mkdirSync(outDir, { recursive: true });
const out = fs.createWriteStream(path.join(outDir, "txs.jsonl"));
let n = 0, noProfile = 0;
for (const sig of [...sigs.keys()]) {
  const tx = await rpc("getTransaction", [sig, { encoding: "jsonParsed", maxSupportedTransactionVersion: 0, commitment: "confirmed" }]);
  if (!tx) continue;
  let states = null;
  try {
    const p = await rpc("surfnet_getTransactionProfile", [sig]);
    const as = p?.value?.transactionProfile?.accountStates ?? {};
    states = {};
    for (const [k, v] of Object.entries(as)) {
      const ch = v.accountChange;
      if (!ch) continue;
      const slim = (a) => a && { lamports: a.lamports, owner: a.owner, data: a.data?.[0] ?? "" };
      if (ch.type === "update") states[k] = { pre: slim(ch.data[0]), post: slim(ch.data[1]) };
      else if (ch.type === "create") states[k] = { pre: null, post: slim(ch.data) };
      else if (ch.type === "delete") states[k] = { pre: slim(ch.data), post: null }; // closed account: the data it had
      else if (ch.type === "unchanged") states[k] = { pre: slim(ch.data), post: slim(ch.data) };
      else states[k] = { type: ch.type, raw: ch.data };
    }
  } catch (e) { noProfile++; }
  out.write(JSON.stringify({ signature: sig, slot: tx.slot, blockTime: tx.blockTime, tx, accountStates: states }) + "\n");
  n++;
}
await new Promise((r) => out.end(r));
fs.writeFileSync(path.join(outDir, "meta.json"), JSON.stringify({ capturedAt: new Date().toISOString(), rpc: RPC, txs: n, noProfile, addresses: [...addrs].length, journeyRows: rows.length }, null, 1));
console.log(`captured ${n} txs (${noProfile} without profile) from ${addrs.size} addresses`);
