// summ.mjs <outdir>: ingest-lag summary of one run.sh run. Prints JSON.
// lag per trades row = created_at (DB now() at insert) - blockTime (from the RPC responses the forwarder saw).
// Split: "live" = tx confirmed after the indexer process started (start file); "history" = older (startup backfill).
// Live rows are decomposed into: chain->first gSFA sighting (poll wait), sighting->getTransaction answer, answer->row.
import { readFileSync, existsSync } from "node:fs";
const O = process.argv[2];
const jl = (f) => existsSync(`${O}/${f}`) ? readFileSync(`${O}/${f}`, "utf8").trim().split("\n").filter(Boolean).map((l) => { try { return JSON.parse(l); } catch { return null; } }).filter(Boolean) : [];
const start = Number(readFileSync(`${O}/start`, "utf8")) * 1000;
const end = existsSync(`${O}/done`) ? Number(readFileSync(`${O}/done`, "utf8")) * 1000 : Date.now();
const rpc = jl("rpc.jsonl");
const st = jl("sigtimes.jsonl");
const q = (a, p) => { if (!a.length) return null; const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.ceil(p * s.length) - 1)]; };
const stats = (a) => ({ n: a.length, p50: q(a, 0.5), p95: q(a, 0.95), max: a.length ? Math.max(...a) : null, mean: a.length ? +(a.reduce((x, y) => x + y, 0) / a.length).toFixed(1) : null });

// ---- RPC
const mins = (end - start) / 60000;
const byMethod = {}; let http = 0, el = 0, s429 = 0, errs = 0;
for (const r of rpc) {
  http++; el += r.n ?? r.methods.length;
  const k = r.methods.length > 1 ? `batch[${r.methods[0]}]` : r.methods[0];
  byMethod[k] ??= { http: 0, elements: 0, s429: 0, other: 0, ms: [] };
  byMethod[k].http++; byMethod[k].elements += r.n ?? r.methods.length; byMethod[k].ms.push(r.ms);
  if (r.status === 429) { s429++; byMethod[k].s429++; } else if (r.status !== 200) { errs++; byMethod[k].other++; }
}
for (const k in byMethod) { const ms = byMethod[k].ms; byMethod[k].ms = { p50: q(ms, 0.5), p95: q(ms, 0.95), max: Math.max(...ms) }; }
// stalls: upstream answers slower than 10 s, and minutes with no 200 at all
const stalls = rpc.filter((r) => r.ms > 10_000).length;
const perMin = {};
for (const r of rpc) { const m = Math.floor((r.t - start) / 60000); perMin[m] ??= { all: 0, ok: 0, s429: 0 }; perMin[m].all++; if (r.status === 200) perMin[m].ok++; if (r.status === 429) perMin[m].s429++; }
const deadMinutes = Object.entries(perMin).filter(([, v]) => v.ok === 0).map(([m]) => +m);

// ---- poll passes: getSignaturesForAddress calls clustered (gap > 60 s starts a new pass)
const gsfa = rpc.filter((r) => r.methods[0] === "getSignaturesForAddress").map((r) => r.t).sort((a, b) => a - b);
const passes = [];
for (const t of gsfa) { const p = passes[passes.length - 1]; if (!p || t - p.last > 60_000) passes.push({ first: t, last: t }); else p.last = t; }
for (const p of passes) {
  const w = rpc.filter((r) => r.t >= p.first && r.t <= p.last + 1);
  p.durS = +((p.last - p.first) / 1000).toFixed(1); p.atMin = +((p.first - start) / 60000).toFixed(1);
  p.http = w.length; p.s429 = w.filter((r) => r.status === 429).length;
  p.gsfa = w.filter((r) => r.methods[0] === "getSignaturesForAddress").length;
  p.gtx = w.filter((r) => /Transaction/.test(r.methods[0])).reduce((a, r) => a + (r.n ?? 1), 0);
  p.other = w.length - p.gsfa - w.filter((r) => /Transaction/.test(r.methods[0])).length;
  delete p.last;
}
const passStarts = passes.map((p) => p.first);
const passGaps = passStarts.slice(1).map((t, i) => +((t - passStarts[i]) / 1000).toFixed(1));

// ---- lag per row
const bt = new Map(), firstSeen = new Map(), gtxAt = new Map();
for (const s of st) {
  if (!s.sig) continue;
  if (typeof s.bt === "number" && !bt.has(s.sig)) bt.set(s.sig, s.bt * 1000);
  if (s.via === "gSFA" && !firstSeen.has(s.sig)) firstSeen.set(s.sig, s.seen);
  if (s.via === "gTx" && !gtxAt.has(s.sig)) gtxAt.set(s.sig, s.seen);
}
const rows = existsSync(`${O}/trades.csv`) ? readFileSync(`${O}/trades.csv`, "utf8").trim().split("\n").slice(1).map((l) => l.split(",")) : [];
const live = [], hist = [], noBt = [];
const parts = { pollWait: [], sigToTx: [], txToRow: [] };
const perRow = [];
for (const r of rows) {
  const sig = r[0], created = Number(r[r.length - 1]) * 1000, b = bt.get(sig);
  if (b == null) { noBt.push(sig); continue; }
  const lag = created - b;
  const rec = { sig: sig.slice(0, 12), slab: r[1].slice(0, 8), liq: r[7] === "t", lagS: +(lag / 1000).toFixed(1), path: "poll" };
  if (b >= start) {
    live.push(lag);
    const fs = firstSeen.get(sig), gx = gtxAt.get(sig);
    if (fs != null) parts.pollWait.push(fs - b);
    if (fs != null && gx != null) parts.sigToTx.push(Math.max(0, gx - fs));
    if (gx != null) parts.txToRow.push(created - gx);
    rec.pollWaitS = fs != null ? +((fs - b) / 1000).toFixed(1) : null;
    rec.sigToTxS = fs != null && gx != null ? +((gx - fs) / 1000).toFixed(1) : null;
    rec.txToRowS = gx != null ? +((created - gx) / 1000).toFixed(1) : null;
    perRow.push(rec);
  } else hist.push(lag);
}
// ---- proxy when few/no trade rows: every signature on a market slab (markets.txt) that confirmed after start.
// sightLag = first gSFA sighting of it on a slab - blockTime; fetchLag = its first getTransaction answer - blockTime.
const slabs = existsSync(`${O}/markets.txt`) ? new Set(readFileSync(`${O}/markets.txt`, "utf8").trim().split("\n")) : new Set();
const sight = [], fetchLag = [], liveSigs = new Set(), seenOnSlab = new Map();
for (const x of st) if (x.via === "gSFA" && slabs.has(x.addr) && !seenOnSlab.has(x.sig)) seenOnSlab.set(x.sig, x.seen);
for (const [sig, seen] of seenOnSlab) {
  const b = bt.get(sig); if (b == null || b < start) continue;
  liveSigs.add(sig); sight.push(seen - b);
  const gx = gtxAt.get(sig); if (gx != null) fetchLag.push(gx - b);
}
const s = (a) => { const x = stats(a.map((v) => v / 1000)); for (const k of ["p50", "p95", "max"]) if (x[k] != null) x[k] = +x[k].toFixed(1); return x; };
const sum = (a) => a.reduce((x, y) => x + y, 0);
const share = sum(live) ? { pollWait: +(sum(parts.pollWait) / sum(live)).toFixed(3), sigToTx: +(sum(parts.sigToTx) / sum(live)).toFixed(3), txToRow: +(sum(parts.txToRow) / sum(live)).toFixed(3) } : null;

console.log(JSON.stringify({
  minutes: +mins.toFixed(1),
  rpc: { http, elements: el, httpPerMin: +(http / mins).toFixed(1), elementsPerMin: +(el / mins).toFixed(1), s429, s429PerMin: +(s429 / mins).toFixed(1), otherErrors: errs, slowOver10s: stalls, minutesWithNo200: deadMinutes, byMethod },
  passes: { count: passes.length, startGapsS: passGaps, list: passes },
  rows: { total: rows.length, live: live.length, history: hist.length, noBlockTime: noBt.length },
  lagLiveS: s(live), lagHistoryS: s(hist),
  decompositionLiveS: { pollWait: s(parts.pollWait), sigToTx: s(parts.sigToTx), txToRow: s(parts.txToRow), shareOfTotalLag: share },
  proxyLiveSlabSigs: { n: liveSigs.size, chainToSightingS: s(sight), chainToTxFetchedS: s(fetchLag), fetchedShare: liveSigs.size ? +(fetchLag.length / liveSigs.size).toFixed(3) : null },
  perRowLive: perRow,
}, null, 1));
