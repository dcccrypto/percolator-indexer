/** Readers against one URL base. node bench/data-path/load.mjs <base> <meta.json> <readers> <seconds> [routes...]
 *  Each reader sends the next request when the last answer arrived (closed loop, keep-alive). Prints median / p95 / max per route as JSON. */
import http from "node:http";
import fs from "node:fs";
const [base, metaFile, readers, secs, ...only] = process.argv.slice(2);
const meta = JSON.parse(fs.readFileSync(metaFile, "utf8")), pick = (a) => a[Math.floor(Math.random() * a.length)];
const ROUTES = {
  health: () => "/health",
  stats: () => "/lean/market-stats",
  candles: () => `/lean/candles?market=${pick(meta.markets)}&secs=${pick([60, 300, 3600])}`,
  trades_trader: () => `/lean/trades?trader=${pick(meta.users)}&limit=50`,
  trades_market: () => `/lean/trades?market=${pick(meta.markets)}&limit=50`,
  trades_all: () => `/lean/trades?limit=50`,
  markets: () => `/lean/markets?limit=500`,
  events_actor: () => `/lean/events?actor=${pick(meta.users)}&limit=100`,
  events_kind: () => `/lean/events?kind=fill&limit=100`,
  events_market: () => `/lean/events?market=${pick(meta.markets)}&limit=100`,
};
const names = only.length ? only : Object.keys(ROUTES);
const agent = new http.Agent({ keepAlive: true, maxSockets: Number(readers) });
const get = (path) => new Promise((res) => { const t = performance.now(); const r = http.get(base + path, { agent }, (m) => { let n = 0; m.on("data", (c) => (n += c.length)); m.on("end", () => res({ ms: performance.now() - t, status: m.statusCode, bytes: n, age: m.headers["x-data-age-ms"] })); }); r.on("error", () => res({ ms: performance.now() - t, status: 0, bytes: 0 })); r.setTimeout(20000, () => r.destroy()); });
const q = (a, p) => { const s = [...a].sort((x, y) => x - y); return s.length ? +s[Math.min(s.length - 1, Math.floor(p * s.length))].toFixed(2) : null; };
const out = {};
for (const n of names) {
  const lat = [], bad = []; let bytes = 0; const end = performance.now() + Number(secs) * 1000, t0 = performance.now();
  await Promise.all(Array.from({ length: Number(readers) }, async () => { while (performance.now() < end) { const r = await get(ROUTES[n]()); (r.status === 200 ? lat : bad).push(r.ms); bytes += r.bytes; } }));
  out[n] = { readers: Number(readers), n: lat.length, errors: bad.length, rps: Math.round(lat.length / ((performance.now() - t0) / 1000)), p50: q(lat, 0.5), p95: q(lat, 0.95), max: q(lat, 1), kbPerReq: lat.length ? +(bytes / lat.length / 1024).toFixed(1) : 0 };
}
console.log(JSON.stringify(out));
