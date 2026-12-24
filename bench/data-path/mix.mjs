/** A realistic crowd: R readers, each opens a page (a weighted route), then waits THINK_MS (+-50 %) before the next request.
 *  node bench/data-path/mix.mjs <base> <meta.json> <readers> <seconds> <think_ms>  -> per-route median / 95 % / max over every request of every reader */
import http from "node:http";
import fs from "node:fs";
const [base, metaFile, readers, secs, think] = process.argv.slice(2);
const meta = JSON.parse(fs.readFileSync(metaFile, "utf8")), pick = (a) => a[Math.floor(Math.random() * a.length)];
const R = [
  [1, "stats", () => "/lean/market-stats"], [2, "trades_trader", () => `/lean/trades?trader=${pick(meta.users)}&limit=50`], [2, "trades_market", () => `/lean/trades?market=${pick(meta.markets)}&limit=50`],
  [1, "candles", () => `/lean/candles?market=${pick(meta.markets)}&secs=${pick([60, 300, 3600])}`], [1, "events_actor", () => `/lean/events?actor=${pick(meta.users)}&limit=100`], [1, "markets", () => "/lean/markets?limit=500"],
];
const total = R.reduce((a, r) => a + r[0], 0), draw = () => { let x = Math.random() * total; for (const r of R) { if ((x -= r[0]) < 0) return r; } return R[0]; };
const agent = new http.Agent({ keepAlive: true, maxSockets: Number(readers) });
const get = (path) => new Promise((res) => { const t = performance.now(); const r = http.get(base + path, { agent }, (m) => { m.resume(); m.on("end", () => res({ ms: performance.now() - t, status: m.statusCode })); }); r.on("error", () => res({ ms: performance.now() - t, status: 0 })); r.setTimeout(20000, () => r.destroy()); });
const lat = Object.fromEntries(R.map((r) => [r[1], []])), bad = Object.fromEntries(R.map((r) => [r[1], 0]));
const end = performance.now() + Number(secs) * 1000, t0 = performance.now();
await Promise.all(Array.from({ length: Number(readers) }, async () => { await new Promise((r) => setTimeout(r, Math.random() * Number(think))); while (performance.now() < end) { const [, name, path] = draw(); const r = await get(path()); if (r.status === 200) lat[name].push(r.ms); else bad[name]++; await new Promise((x) => setTimeout(x, Number(think) * (0.5 + Math.random()))); } }));
const q = (a, p) => { const s = [...a].sort((x, y) => x - y); return s.length ? +s[Math.min(s.length - 1, Math.floor(p * s.length))].toFixed(2) : null; };
const out = { readers: Number(readers), think_ms: Number(think), rps: Math.round(Object.values(lat).reduce((a, l) => a + l.length, 0) / ((performance.now() - t0) / 1000)), routes: {} };
const all = []; for (const [k, l] of Object.entries(lat)) { out.routes[k] = { n: l.length, errors: bad[k], p50: q(l, 0.5), p95: q(l, 0.95), max: q(l, 1) }; all.push(...l); }
out.all = { n: all.length, errors: Object.values(bad).reduce((a, b) => a + b, 0), p50: q(all, 0.5), p95: q(all, 0.95), max: q(all, 1) };
console.log(JSON.stringify(out));
