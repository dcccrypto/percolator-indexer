// usage: node probe.mjs <address> [limit]  — read-only devnet getSignaturesForAddress; prints age (s) of newest sigs.
const [addr, limit = "100"] = process.argv.slice(2);
const r = await fetch("https://api.devnet.solana.com", {
  method: "POST",
  headers: { "content-type": "application/json" },
  body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "getSignaturesForAddress", params: [addr, { limit: Number(limit) }] }),
});
const j = await r.json();
const res = j.result ?? [];
const now = Date.now() / 1000;
console.log("status", r.status, "n", res.length, "newest ages s", res.slice(0, 8).map((x) => Math.round(now - x.blockTime)), "oldest age s", res.length ? Math.round(now - res[res.length - 1].blockTime) : null, "errs", res.filter((x) => x.err).length);
