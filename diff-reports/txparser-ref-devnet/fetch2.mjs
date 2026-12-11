// READ-ONLY devnet pull (J-20261211-IDX-DIFF-REPORT-TXPARSERREFDEVNET).
// usage:
//   node fetch2.mjs list <outDir> <address> <setName> <pages> [before]   -> <setName>-sigs.json (all sigs incl. failed)
//   node fetch2.mjs txs  <outDir> <sigsFile.json> <max>                  -> tx/<sig>.json for the first <max> sigs (incl. failed)
// getSignaturesForAddress limit 1000 per page (finalized); getTransaction jsonParsed, maxSupportedTransactionVersion 1.
// Appends call counts to <outDir>/rpc-calls.json. Cached txs are not refetched.
import { writeFileSync, existsSync, mkdirSync, readFileSync } from "node:fs";

const RPC = "https://api.devnet.solana.com";
const calls = { getSignaturesForAddress: 0, getTransaction: 0, retries429: 0, errors: 0 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let total = 0;
const CAP = 1500;

async function rpc(method, params) {
  for (let attempt = 0; attempt < 12; attempt++) {
    if (++total > CAP) throw new Error("call cap reached");
    calls[method]++;
    try {
      const r = await fetch(RPC, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }), signal: AbortSignal.timeout(30000) });
      if (r.status === 429) { calls.retries429++; await sleep(2500); continue; }
      const j = await r.json();
      if (j.error) { calls.errors++; if (attempt < 3) { await sleep(1500); continue; } throw new Error(`${method}: ${JSON.stringify(j.error)}`); }
      return j.result;
    } catch (e) {
      calls.errors++;
      if (attempt >= 3 || String(e).includes("call cap")) throw e;
      await sleep(2000);
    }
  }
  throw new Error(`${method}: gave up`);
}

const [mode, out, a, b, c, d] = process.argv.slice(2);
mkdirSync(`${out}/tx`, { recursive: true });
const log = (extra) => {
  const f = `${out}/rpc-calls.json`;
  const prev = existsSync(f) ? JSON.parse(readFileSync(f, "utf8")) : [];
  prev.push({ at: new Date().toISOString(), mode, args: [a, b, c], rpc: RPC, ...calls, ...extra });
  writeFileSync(f, JSON.stringify(prev, null, 1));
};

if (mode === "list") {
  const address = a, setName = b, pages = Number(c ?? 1);
  let before = d, all = [];
  for (let p = 0; p < pages; p++) {
    const page = await rpc("getSignaturesForAddress", [address, { limit: 1000, commitment: "finalized", ...(before ? { before } : {}) }]);
    all = all.concat(page);
    if (page.length < 1000) break;
    before = page.at(-1).signature;
  }
  writeFileSync(`${out}/${setName}-sigs.json`, JSON.stringify(all, null, 1));
  const t = (s) => (s?.blockTime ? new Date(s.blockTime * 1000).toISOString() : null);
  const summary = { address, setName, sigs: all.length, failed: all.filter((s) => s.err).length, slots: [all.at(-1)?.slot, all[0]?.slot], time: [t(all.at(-1)), t(all[0])] };
  console.log(JSON.stringify(summary));
  log(summary);
} else if (mode === "txs") {
  const sigs = JSON.parse(readFileSync(a, "utf8")).map((s) => (typeof s === "string" ? s : s.signature));
  const max = Number(b ?? 300);
  let fetched = 0, cached = 0, missing = 0;
  for (const s of sigs.slice(0, max)) {
    const f = `${out}/tx/${s}.json`;
    if (existsSync(f)) { cached++; continue; }
    let tx;
    try { tx = await rpc("getTransaction", [s, { encoding: "jsonParsed", maxSupportedTransactionVersion: 1, commitment: "finalized" }]); }
    catch (e) { console.log("ERR", s, String(e).slice(0, 200)); missing++; if (String(e).includes("call cap")) break; continue; }
    if (!tx) { missing++; continue; }
    writeFileSync(f, JSON.stringify(tx));
    fetched++;
    if (fetched % 25 === 0) console.log(`fetched ${fetched}`);
    await sleep(120);
  }
  console.log(JSON.stringify({ fetched, cached, missing, calls }));
  log({ fetched, cached, missing });
}
