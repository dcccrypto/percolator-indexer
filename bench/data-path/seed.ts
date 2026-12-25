/** Build a synthetic Lean indexer database at launch scale, with the REAL schema (LocalLeanStore + MarketData create it).
 *  tsx bench/data-path/seed.ts <out.sqlite> [--markets 200] [--users 1000] [--trades 100000] [--events 200000] [--days 7]
 *  Row shapes are copied from a real devnet row (see real-trade.json / real-event.json). Deterministic (seeded). */
import fs from "node:fs";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";

const arg = (n: string, d: number) => { const i = process.argv.indexOf(n); return i > 0 ? Number(process.argv[i + 1]) : d; };
const out = process.argv[2];
const M = arg("--markets", 200), U = arg("--users", 1000), T = arg("--trades", 100000), E = arg("--events", 200000), DAYS = arg("--days", 7);
if (!out) throw new Error("usage: seed.ts <out.sqlite>");
for (const s of ["", "-wal", "-shm"]) fs.rmSync(out + s, { force: true });
let seed = 12345;
const rnd = () => { seed = (seed * 1664525 + 1013904223) >>> 0; return seed / 2 ** 32; };
const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const key = (n = 44) => Array.from({ length: n }, () => B58[Math.floor(rnd() * 58)]).join("");
const here = new URL(".", import.meta.url).pathname;
const tradeT = JSON.parse(fs.readFileSync(here + "real-trade.json", "utf8")), eventT = JSON.parse(fs.readFileSync(here + "real-event.json", "utf8"));

const store = new LocalLeanStore(out);
const data = new MarketData(store.db, {}, [], Date.now);
const db = store.db, now = Date.now(), span = DAYS * 86_400_000;
const markets = Array.from({ length: M }, () => key()), users = Array.from({ length: U }, () => key());
db.exec("BEGIN");
const insM = db.prepare("INSERT INTO markets (slab_address,status,row,indexed_at) VALUES (?,?,?,?)");
markets.forEach((m, i) => insM.run(m, "active", JSON.stringify({ slab_address: m, status: "active", symbol: `T${i}`, created_at: new Date(now - rnd() * span).toISOString() }), now - (M - i) * 1000));
const insT = db.prepare("INSERT INTO trades (tx_signature,leg_index,slab_address,trader,side,size,price,fee,is_liquidation,created_at,kind,row) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)");
const insS = db.prepare("INSERT INTO seen (signature,slot) VALUES (?,?)");
const insE = db.prepare("INSERT INTO lean_events (signature,ix_index,inner_index,kind,slab_address,actor,subject,amount,slot,block_time,row) VALUES (?,?,?,?,?,?,?,?,?,?,?)");
const sigs: string[] = [];
for (let i = 0; i < T; i++) {
  const sig = key(88), m = markets[Math.floor(rnd() ** 2 * M)], u = users[Math.floor(rnd() * U)], at = new Date(now - span * (1 - i / T)).toISOString();
  const t = { ...tradeT, tx_signature: sig, slab_address: m, trader: u, created_at: at, size: String(1000 + Math.floor(rnd() * 1e6)), price: 1 + rnd() * 100, leg_index: 0 };
  insT.run(sig, 0, m, u, rnd() < 0.5 ? "long" : "short", t.size, t.price, t.fee, 0, at, null, JSON.stringify(t)); insS.run(sig, 536_000_000 + i); sigs.push(sig);
}
const KINDS = [["risk_controller_event", 0.45], ["fill", 0.2], ["collateral_deposit", 0.1], ["portfolio_open", 0.08], ["launcher_event", 0.05], ["collateral_withdraw", 0.05], ["relay_crank", 0.04], ["unresolved_fill", 0.03]] as const;
for (let i = 0; i < E; i++) {
  let r = rnd(), kind = KINDS[0][0]; for (const [k, p] of KINDS) { if (r < p) { kind = k; break; } r -= p; }
  const sig = sigs[i % sigs.length] ?? key(88), m = markets[Math.floor(rnd() * M)], u = users[Math.floor(rnd() * U)], slot = 536_000_000 + Math.floor((i / E) * T), at = new Date(now - span * (1 - i / E)).toISOString();
  const e = { ...eventT, signature: sig, ix_index: i % 5, inner_index: i, kind, slab_address: m, actor: u, subject: users[Math.floor(rnd() * U)], slot, block_time: at };
  insE.run(sig, i % 5, i, kind, m, u, e.subject, "1000", slot, at, JSON.stringify(e));
}
// a day of 1-minute candles for every market
const insC = db.prepare("INSERT INTO candles_1m (market,t,first_ms,o,h,l,c,o_slot,c_slot,fund,fund_slots,fund_from) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)");
const t0 = Math.floor(now / 60_000) * 60_000 - 1440 * 60_000;
for (const m of markets) { let p = 1e6 * (1 + rnd() * 100); for (let k = 0; k < 1440; k++) { const o = p; p *= 1 + (rnd() - 0.5) * 0.002; insC.run(m, t0 + k * 60_000, t0 + k * 60_000, Math.round(o), Math.round(Math.max(o, p)), Math.round(Math.min(o, p)), Math.round(p), 1, 2, (rnd() - 0.5) * 10, 150, t0 + k * 60_000); } }
db.exec("COMMIT");
store.setMeta("backfilled", new Date().toISOString());
fs.writeFileSync(out + ".meta.json", JSON.stringify({ markets, users: users.slice(0, 50) }));
console.log(JSON.stringify({ out, size_mb: +(fs.statSync(out).size / 1e6).toFixed(1), counts: store.counts() }));
