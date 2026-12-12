// diff.mjs <outdir> : cold vs warm per window (every stored column except surrogate/time columns), RPC deltas,
// lot-0 rows, held/skipped. Writes <outdir>/diff.json, <outdir>/union-cold.json (for compare.mts), chainlot-live.json.
import { readFileSync, writeFileSync, existsSync } from "node:fs";
const OUT = process.argv[2];
const plan = readFileSync(`${OUT}/plan.txt`, "utf8").trim().split("\n").map((l) => l.split(" "));
const live = JSON.parse(readFileSync(`${OUT}/live.json`, "utf8"));
const lot = Object.fromEntries(live.accounts.map((a) => [a.market, a.lot0]));
writeFileSync(`${OUT}/chainlot-live.json`, JSON.stringify({ out: live.accounts.map((a) => ({ market: a.market, liveLot: [a.lot0] })) }));
const DROP = new Set(["id", "created_at", "updated_at", "inserted_at"]);
const key = (r) => `${r.tx_signature}|${r.asset_index}|${r.leg_index}`;
const norm = (r) => JSON.stringify(Object.fromEntries(Object.entries(r).filter(([k]) => !DROP.has(k)).sort()));
const rd = (n, m) => JSON.parse(readFileSync(`${OUT}/runs/${n}-${m}/result.json`, "utf8"));
const lines = (p) => (existsSync(p) ? readFileSync(p, "utf8").trim().split("\n").filter(Boolean) : []);
const rows = []; const union = []; const diffs = [];
const tot = { windows: 0, windowTxs: 0, cold: 0, warm: 0, onlyCold: 0, onlyWarm: 0, differ: 0, lot0Rows: 0, nonZeroPriceLotExp: 0, coldSkipped: 0, warmSkipped: 0, coldHoldLines: 0, coldMarketReads: 0, warmMarketReads: 0, coldCalls: 0, warmCalls: 0 };
for (const [name, market] of plan) {
  if (!existsSync(`${OUT}/runs/${name}-cold/result.json`) || !existsSync(`${OUT}/runs/${name}-warm/result.json`)) { rows.push({ name, missing: true }); continue; }
  const c = rd(name, "cold"), w = rd(name, "warm");
  const C = new Map(c.trades.map((r) => [key(r), r])), W = new Map(w.trades.map((r) => [key(r), r]));
  let onlyC = 0, onlyW = 0, differ = 0;
  for (const [k, r] of C) { if (!W.has(k)) { onlyC++; diffs.push({ name, k, only: "cold" }); } else if (norm(r) !== norm(W.get(k))) { differ++; diffs.push({ name, k, cold: r, warm: W.get(k) }); } }
  for (const k of W.keys()) if (!C.has(k)) { onlyW++; diffs.push({ name, k, only: "warm" }); }
  // a lot>0 market row stored at lot 0 = price equals the engine per-lot price (price_e6/1e6) instead of /10^(6+lot); detected
  // independently by compare.mts; here: rows with price_lot_exp != 0 (the row's own claim of a non-per-token price)
  const nz = c.trades.filter((r) => Number(r.price_lot_exp ?? 0) !== 0).length;
  const mreads = (res) => res.slabReads.filter((s) => s.addr === market).length;
  const ncalls = (res) => Object.entries(res.calls).filter(([k]) => !k.startsWith("http:")).reduce((a, [, v]) => a + v, 0);
  const sc = lines(`${OUT}/runs/${name}-cold/skipped.jsonl`).length, sw = lines(`${OUT}/runs/${name}-warm/skipped.jsonl`).length;
  const hold = c.logLines.filter((l) => /holding the cursor|lot_exp unreadable/i.test(l)).length;
  const r = { name, market: market.slice(0, 8), lot: lot[market], windowTxs: c.windowSigs.length, windowFirst: c.windowSigs.at(-1), windowLast: c.windowSigs[0],
    coldAtStart: c.coldAtStart, warmAtBackfillStart: w.atBackfillStart, coldLotAfter: c.lotAfter, hasBackfilled: [c.hasBackfilled, w.hasBackfilled],
    cold: c.trades.length, warm: w.trades.length, onlyCold: onlyC, onlyWarm: onlyW, differ, nonZeroPriceLotExp: nz, coldSkipped: sc, warmSkipped: sw, coldHoldLines: hold,
    coldMarketReads: mreads(c), warmMarketReads: mreads(w), coldCalls: c.calls, warmCalls: w.calls, coldWallMs: c.wallMs, warmWallMs: w.wallMs };
  rows.push(r);
  tot.windows++; tot.windowTxs += r.windowTxs; tot.cold += r.cold; tot.warm += r.warm; tot.onlyCold += onlyC; tot.onlyWarm += onlyW; tot.differ += differ;
  tot.nonZeroPriceLotExp += nz; tot.coldSkipped += sc; tot.warmSkipped += sw; tot.coldHoldLines += hold; tot.coldMarketReads += r.coldMarketReads; tot.warmMarketReads += r.warmMarketReads;
  tot.coldCalls += ncalls(c); tot.warmCalls += ncalls(w);
  for (const t of c.trades) union.push({ ...t, _window: name });
}
writeFileSync(`${OUT}/diff.json`, JSON.stringify({ tot, rows, diffs }, null, 1));
writeFileSync(`${OUT}/union-cold.json`, JSON.stringify({ trades: union }));
console.log(JSON.stringify(tot));
for (const r of rows) console.log(JSON.stringify({ ...r, coldCalls: undefined, warmCalls: undefined, coldCallsN: r.coldCalls && Object.entries(r.coldCalls).filter(([k]) => !k.startsWith("http:")), warmCallsN: r.warmCalls && Object.entries(r.warmCalls).filter(([k]) => !k.startsWith("http:")) }));
