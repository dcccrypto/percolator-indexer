// Real RpcLimiter (+ paceConnection, deadlineFetch, fetchParsedTxsTolerant, shared withRetry) against public devnet.
// Usage: tsx run.mts <label> <minIntervalMs> <durationS> [burstAtS|-] [jumps e.g. 60:+60000,120:-60000]
import { AsyncLocalStorage } from "node:async_hooks";
import { readFileSync, writeFileSync, existsSync } from "node:fs";
import { Connection, PublicKey } from "@solana/web3.js";
import { withRetry } from "@percolatorct/shared";

const WT = "/Users/khubair/agent-work/wt/J-20261212-IDX-REPORT-RPCLIMITERFREEDEVNET";
const { RpcLimiter, paceConnection } = await import(WT + "/src/lib/rpcLimiter.ts");
const { deadlineFetch, rpcCallTimeoutMs } = await import(WT + "/src/lib/rpcDeadline.ts");
const { fetchParsedTxsTolerant } = await import(WT + "/src/lib/tolerantTxFetch.ts");

const OUT = new URL("./out/", import.meta.url).pathname;
const [label, intervalArg, durArg, burstArg = "-", jumpsArg = ""] = process.argv.slice(2);
const MIN_INTERVAL = Number(intervalArg);
const DUR_MS = Number(durArg) * 1000;
const BURST_AT = burstArg === "-" ? null : Number(burstArg) * 1000;
const JUMPS = jumpsArg ? jumpsArg.split(",").map((s) => { const [a, b] = s.split(":"); return { at: Number(a) * 1000, by: Number(b) }; }) : [];
const URL_PUBLIC = "https://api.devnet.solana.com"; // shared config fallbackRpcUrl default; the primary default needs a Helius key (unset here)
const PROGRAM = new PublicKey("5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe");
const N_MARKETS = 8;

// ---- quiet + count the retry chatter of web3 (internal 429 retry) and withRetry
const chatter = { web3_429_retry: 0, withRetry_429: 0, withRetry_other: 0 };
console.error = (...a: unknown[]) => { const s = String(a[0]); if (s.includes("Server responded with 429")) chatter.web3_429_retry++; else process.stderr.write(s.slice(0, 200) + "\n"); };
console.warn = (...a: unknown[]) => { const s = String(a[0]); if (s.includes("[Retry]")) { if (s.includes("429")) chatter.withRetry_429++; else chatter.withRetry_other++; } };

// ---- clock: monotonic for measurement, patched Date.now for the limiter's default clock
const T0 = performance.now();
const mono = () => performance.now() - T0;
const realNow = Date.now.bind(Date);
let clockOffset = 0;
Date.now = () => realNow() + clockOffset;

type Req = { t: number; m: string; n: number; st: number; ms: number; codes?: number[]; err?: string; call?: number };
type Call = { id: number; m: string; t: number; end: number; http: number; outcome: string; market: number };
const reqs: Req[] = [];
const calls: Call[] = [];
const als = new AsyncLocalStorage<Call>();

async function countingFetch(input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]): Promise<Response> {
  let m = "?"; let n = 1;
  try { const b = JSON.parse(String(init?.body)); if (Array.isArray(b)) { m = `${b[0]?.method}[x${b.length}]`; n = b.length; } else m = b.method; } catch { /* */ }
  const call = als.getStore();
  if (call) call.http++;
  const r: Req = { t: mono(), m, n, st: 0, ms: 0, call: call?.id };
  reqs.push(r);
  const t0 = performance.now();
  try {
    const res = await fetch(input, init);
    r.st = res.status;
    if (res.status === 200) {
      const txt = await res.clone().text();
      r.ms = performance.now() - t0;
      if (txt.includes('"error"')) {
        try {
          const j = JSON.parse(txt);
          const codes = (Array.isArray(j) ? j : [j]).filter((x) => x && x.error).map((x) => Number(x.error.code));
          if (codes.length) r.codes = codes;
        } catch { /* */ }
      }
    } else r.ms = performance.now() - t0;
    return res;
  } catch (e) {
    r.ms = performance.now() - t0;
    r.err = `${(e as Error).name}: ${String((e as Error).message).slice(0, 60)}`;
    throw e;
  }
}

const conn = new Connection(URL_PUBLIC, { commitment: "confirmed", fetch: deadlineFetch(rpcCallTimeoutMs(), countingFetch) as never });
let callSeq = 0;
let curMarket = -1;
// Inner proxy (under the limiter): one logical call per invocation, so HTTP requests beyond the first are web3's own unpaced 429 retries.
const tracked = new Proxy(conn, {
  get(t, p, r) {
    const v = Reflect.get(t, p, r);
    if (typeof v !== "function") return v;
    if (p !== "getSignaturesForAddress" && p !== "getParsedTransactions" && p !== "getParsedTransaction") return v.bind(t);
    return (...args: unknown[]) => {
      const c: Call = { id: ++callSeq, m: String(p), t: mono(), end: 0, http: 0, outcome: "pending", market: curMarket };
      calls.push(c);
      return als.run(c, async () => {
        try { const out = await (v as (...a: unknown[]) => Promise<unknown>).apply(t, args); c.outcome = "ok"; return out; }
        catch (e) { const s = String((e as Error)?.message ?? e); c.outcome = /^429\b/.test(s) ? "429" : s.slice(0, 50); throw e; }
        finally { c.end = mono(); }
      });
    };
  },
});
const limEvents: { t: number; attempt: number; backoffMs: number }[] = [];
const limiter = new RpcLimiter({ minIntervalMs: MIN_INTERVAL, onRateLimited: (i: { attempt: number; backoffMs: number }) => limEvents.push({ t: mono(), ...i }) });
const paced = paceConnection(tracked, limiter);

// ---- markets: largest program accounts (cached across runs)
async function slow<T>(fn: () => Promise<T>): Promise<T> {
  for (let i = 0; ; i++) { try { return await fn(); } catch (e) { if (i >= 8) throw e; await new Promise((r) => setTimeout(r, 5000)); } }
}
async function markets(): Promise<string[]> {
  const f = OUT + "markets.json";
  if (existsSync(f)) return JSON.parse(readFileSync(f, "utf8"));
  const plain = new Connection(URL_PUBLIC, { commitment: "confirmed", disableRetryOnRateLimit: true });
  const accts = await slow(() => plain.getProgramAccounts(PROGRAM, { dataSlice: { offset: 0, length: 0 } }));
  const keys = accts.map((a) => a.pubkey);
  const sized: { k: string; s: number }[] = [];
  for (let i = 0; i < keys.length; i += 100) {
    const inf = await slow(() => plain.getMultipleAccountsInfo(keys.slice(i, i + 100)));
    inf.forEach((x, j) => { if (x) sized.push({ k: keys[i + j].toBase58(), s: x.data.length }); });
  }
  const big = sized.filter((x) => x.s >= 4000).sort((a, b) => a.k.localeCompare(b.k));
  // prefer accounts that have history: keep the first N with >= 1 signature
  const out: string[] = [];
  for (const b of big) {
    if (out.length >= N_MARKETS) break;
    const s = await slow(() => plain.getSignaturesForAddress(new PublicKey(b.k), { limit: 50 }));
    if (s.length >= 20) out.push(b.k);
    await new Promise((r) => setTimeout(r, 1500));
  }
  writeFileSync(f, JSON.stringify(out));
  return out;
}

const mk = await markets();
console.log(`[${label}] markets=${mk.length} interval=${MIN_INTERVAL}ms dur=${DUR_MS / 1000}s burst=${BURST_AT} jumps=${JSON.stringify(JUMPS)} rpcTimeout=${rpcCallTimeoutMs()}`);
await new Promise((r) => setTimeout(r, 15_000)); // let devnet's window drain after setup
const START = mono();
const el = () => mono() - START;

// ---- side events
const burst: { st: number; err?: string }[] = [];
if (BURST_AT !== null) setTimeout(async () => {
  const raw = new Connection(URL_PUBLIC, { commitment: "confirmed", disableRetryOnRateLimit: true });
  await Promise.all(Array.from({ length: 60 }, async () => {
    try { await raw.getSignaturesForAddress(PROGRAM, { limit: 1 }); burst.push({ st: 200 }); }
    catch (e) { const s = String((e as Error).message); burst.push({ st: /^429/.test(s) ? 429 : 0, err: s.slice(0, 40) }); }
  }));
}, BURST_AT);
const jumpLog: { at: number; by: number }[] = [];
for (const j of JUMPS) setTimeout(() => { clockOffset += j.by; jumpLog.push({ at: el(), by: j.by }); }, j.at);

// ---- the loop: indexer poll-pass shape (markets in sequence), walking each market's history backwards so every step
// fetches real transactions: gSFA(limit 50, before cursor) with withRetry(3), then getParsedTransactions batches of 10
// through fetchParsedTxsTolerant with withRetry(2) (TradeIndexer.ts:144-146, :768-769).
const per = mk.map((k) => ({ k: k.slice(0, 8), steps: 0, ok: 0, fail: 0, txs: 0, okTimes: [] as number[], failWhy: {} as Record<string, number> }));
const cursor = new Map<number, string | undefined>();
const retry = <R,>(fn: () => Promise<R>, lbl: string) => withRetry(fn, { maxRetries: 2, baseDelayMs: 1000, label: lbl });
let txFetched = 0;
outer: while (true) {
  for (let i = 0; i < mk.length; i++) {
    if (el() >= DUR_MS) break outer;
    curMarket = i;
    const p = per[i];
    p.steps++;
    try {
      const before = cursor.get(i);
      const sigs = await withRetry(() => paced.getSignaturesForAddress(new PublicKey(mk[i]), { limit: 50, ...(before ? { before } : {}) }),
        { maxRetries: 3, baseDelayMs: 1000, label: `gSFA(${p.k})` });
      const valid = sigs.filter((s) => !s.err).map((s) => s.signature);
      let failed: unknown = null;
      for (let b = 0; b < valid.length && !failed; b += 10) {
        const r = await fetchParsedTxsTolerant(paced, valid.slice(b, b + 10), retry);
        if (r.failed) failed = r.error ?? "failed";
        else { const got = r.txs.filter(Boolean).length; p.txs += got; txFetched += got; }
      }
      if (failed) throw failed;
      cursor.set(i, sigs.length === 50 ? sigs[sigs.length - 1].signature : undefined);
      p.ok++; p.okTimes.push(el());
    } catch (e) {
      p.fail++;
      const s = String((e as Error)?.message ?? e);
      const why = /^429/.test(s) ? "429" : s.slice(0, 40);
      p.failWhy[why] = (p.failWhy[why] ?? 0) + 1;
    }
  }
}
const WALL = el();
await new Promise((r) => setTimeout(r, 1000));

// ---- summary
const q = (a: number[], p: number) => { if (!a.length) return null; const s = [...a].sort((x, y) => x - y); return Math.round(s[Math.min(s.length - 1, Math.floor(p * s.length))]); };
const inRun = reqs.filter((r) => r.t >= START && r.t <= START + WALL);
const byM: Record<string, { http: number; rpcCalls: number; s429: number; rpc429: number; otherErr: number; p50: number | null; p95: number | null }> = {};
for (const r of inRun) {
  const k = r.m.replace(/\[x\d+\]/, "[batch]");
  const o = (byM[k] ??= { http: 0, rpcCalls: 0, s429: 0, rpc429: 0, otherErr: 0, p50: 0, p95: 0 });
  o.http++; o.rpcCalls += r.n;
  if (r.st === 429) o.s429++;
  else if (r.codes?.some((c) => c === 429 || c === -32429)) o.rpc429++;
  else if (r.err || r.st !== 200 || r.codes) o.otherErr++;
}
for (const k of Object.keys(byM)) {
  const ms = inRun.filter((r) => r.m.replace(/\[x\d+\]/, "[batch]") === k && r.st === 200 && !r.codes).map((r) => r.ms);
  byM[k].p50 = q(ms, 0.5); byM[k].p95 = q(ms, 0.95);
}
const runCalls = calls.filter((c) => c.t >= START && c.t <= START + WALL);
const callLat: Record<string, { n: number; ok: number; p50: number | null; p95: number | null; multiHttp: number }> = {};
for (const m of [...new Set(runCalls.map((c) => c.m))]) {
  const cs = runCalls.filter((c) => c.m === m);
  callLat[m] = { n: cs.length, ok: cs.filter((c) => c.outcome === "ok").length, p50: q(cs.filter((c) => c.outcome === "ok").map((c) => c.end - c.t), 0.5), p95: q(cs.filter((c) => c.outcome === "ok").map((c) => c.end - c.t), 0.95), multiHttp: cs.filter((c) => c.http > 1).length };
}
// pace: gaps between consecutive logical-call starts (all calls go through the limiter, sequential loop)
const starts = runCalls.map((c) => c.t).sort((a, b) => a - b);
const gaps = starts.slice(1).map((t, i) => t - starts[i]);
// gap after a call that saw >=1 HTTP 429 vs after a clean call
const reqByCall = new Map<number, Req[]>();
for (const r of inRun) if (r.call) (reqByCall.get(r.call) ?? reqByCall.set(r.call, []).get(r.call)!).push(r);
const sorted = [...runCalls].sort((a, b) => a.t - b.t);
const gapAfter429: number[] = []; const gapAfterClean: number[] = []; const gapAfterLimiter429: number[] = [];
for (let i = 0; i + 1 < sorted.length; i++) {
  const saw = (reqByCall.get(sorted[i].id) ?? []).some((r) => r.st === 429 || r.codes?.some((c) => c === 429 || c === -32429));
  const g = sorted[i + 1].t - sorted[i].end; // idle time after this call ended before the next started
  if (sorted[i].outcome === "429") gapAfterLimiter429.push(g);
  else if (saw) gapAfter429.push(g); else gapAfterClean.push(g);
}
// 10 s buckets
const buckets: { s: number; http: number; rpcCalls: number; s429: number; rpc429: number; txs?: number }[] = [];
for (let s = 0; s * 10_000 < WALL; s++) {
  const rs = inRun.filter((r) => r.t - START >= s * 10_000 && r.t - START < (s + 1) * 10_000);
  buckets.push({ s: s * 10, http: rs.length, rpcCalls: rs.reduce((a, r) => a + r.n, 0), s429: rs.filter((r) => r.st === 429).length, rpc429: rs.filter((r) => r.codes?.some((c) => c === 429 || c === -32429)).length });
}
const httpTotal = inRun.length;
const s429 = inRun.filter((r) => r.st === 429).length;
const rpc429 = inRun.filter((r) => r.st === 200 && r.codes?.some((c) => c === 429 || c === -32429)).length;
const other = inRun.filter((r) => !(r.st === 429) && !(r.codes?.some((c) => c === 429 || c === -32429)) && (r.err || r.st !== 200 || r.codes)).length;
const marketGap = per.map((p) => { const t = [0, ...p.okTimes, WALL]; let mx = 0; for (let i = 1; i < t.length; i++) mx = Math.max(mx, t[i] - t[i - 1]); return { k: p.k, steps: p.steps, ok: p.ok, fail: p.fail, txs: p.txs, maxNoProgressS: Math.round(mx / 100) / 10, failWhy: p.failWhy }; });
const summary = {
  label, minIntervalMs: MIN_INTERVAL, targetRps: MIN_INTERVAL ? 1000 / MIN_INTERVAL : null, wallS: Math.round(WALL / 1000),
  http: httpTotal, rpcCalls: inRun.reduce((a, r) => a + r.n, 0), httpRps: +(httpTotal / (WALL / 1000)).toFixed(2),
  http429: s429, rpc429InBody: rpc429, pct429: +((100 * (s429 + rpc429)) / Math.max(1, httpTotal)).toFixed(2), otherErr: other,
  otherErrKinds: Object.entries(inRun.filter((r) => r.err || (r.st !== 200 && r.st !== 429) || (r.codes && !r.codes.some((c) => c === 429 || c === -32429))).reduce((a: Record<string, number>, r) => { const k = r.err ?? (r.st !== 200 ? `HTTP ${r.st}` : `rpc ${r.codes}`); a[k] = (a[k] ?? 0) + 1; return a; }, {})),
  byMethod: byM, callLatency: callLat, txFetched, txPerS: +(txFetched / (WALL / 1000)).toFixed(2),
  limiterRateLimited: limiter.rateLimited, limiterRetryEvents: limEvents.length, chatter,
  pace: { callStartGapP50: q(gaps, 0.5), callStartGapP05: q(gaps, 0.05), minGap: q(gaps, 0), idleAfterCleanP50: q(gapAfterClean, 0.5), idleAfterHttp429P50: q(gapAfter429, 0.5), nAfterHttp429: gapAfter429.length, idleAfterLimiter429P50: q(gapAfterLimiter429, 0.5), nAfterLimiter429: gapAfterLimiter429.length },
  markets: marketGap, burst: BURST_AT === null ? null : { at: BURST_AT / 1000, n: burst.length, s429: burst.filter((b) => b.st === 429).length }, jumps: jumpLog,
};
writeFileSync(`${OUT}${label}.json`, JSON.stringify({ summary, buckets, limEvents, calls: runCalls.map((c) => ({ ...c, t: Math.round(c.t - START), end: Math.round(c.end - START) })), reqs: inRun.map((r) => ({ ...r, t: Math.round(r.t - START), ms: Math.round(r.ms) })) }));
console.log(JSON.stringify(summary, null, 1));
process.exit(0);
