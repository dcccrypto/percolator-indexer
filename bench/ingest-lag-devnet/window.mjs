// window.mjs <address> <fromUnix> <toUnix>: read-only; pages getSignaturesForAddress (1000/page, 429 retry) and counts
// signatures with blockTime in [from, to] (ok / failed). Used on the 5NGg matcher DfTxJUT5 (= TradeCpi trade txs).
const [addr, from, to] = process.argv.slice(2).map((x, i) => (i ? Number(x) : x));
const call = async (params) => {
  for (let a = 0; a < 12; a++) {
    const r = await fetch("https://api.devnet.solana.com", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "getSignaturesForAddress", params }) });
    if (r.status === 200) { const j = await r.json(); if (j.result) return j.result; }
    await new Promise((ok) => setTimeout(ok, 2000 * (a + 1)));
  }
  throw new Error("gave up");
};
let before, ok = 0, failed = 0, pages = 0, oldest = Infinity, newestInWin = null, oldestInWin = null;
while (pages < 20) {
  const res = await call([addr, { limit: 1000, ...(before ? { before } : {}) }]);
  pages++;
  if (!res.length) break;
  for (const s of res) {
    oldest = Math.min(oldest, s.blockTime);
    if (s.blockTime >= from && s.blockTime <= to) { s.err ? failed++ : ok++; newestInWin ??= s.blockTime; oldestInWin = s.blockTime; }
  }
  if (oldest < from) break;
  before = res[res.length - 1].signature;
}
console.log(JSON.stringify({ addr, from, to, inWindowOk: ok, inWindowFailed: failed, pages, newestInWin, oldestInWin, oldestSeen: oldest }));
