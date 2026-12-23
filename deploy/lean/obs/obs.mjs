// obs.mjs: error reporting to Sentry for a Percolator Node service, with no dependencies and no change to the service's code.
//   node --import /app/deploy/lean/obs/obs.mjs <entry>      (entry.sh puts it in NODE_OPTIONS when a DSN file exists)
// The DSN is a SECRET FILE: SENTRY_DSN_FILE=/run/secrets/sentry-dsn (first line). It is read once, kept in this module only, and is never put in the
// environment, never logged, never sent anywhere but the Sentry host it names. No file, an empty file or a bad DSN = inert (one line on stderr, no content).
// Observe only: no exit-behaviour change (a process that would crash still crashes), no auto-instrumentation. Port of the Mac's svc/obs/obs-preload.mjs
// (same scrubbing, same rate limits) with the SDK replaced by hand-built envelopes.
// env: OBS_START_MARKER=0 (no "started" event: for a short-lived process run in a loop), OBS_COMPONENT (keeper|pusher|indexer|monitor|gateway), OBS_ENV (devnet|mainnet, default devnet), OBS_RELEASE, OBS_ENTRY_MATCH (regex on argv[1]:
//   only the real service process reports, not tsx wrappers or helper scripts), OBS_THROTTLE_BURST (3) / OBS_THROTTLE_WINDOW_MS (600000) / OBS_GLOBAL_MAX (30).
// Keep the copies in percolator-oracle-keeper, percolator-indexer and percolator-infra byte-identical (each repo's CI runs obs.test.mjs against its copy).
import fs from "node:fs";
import os from "node:os";
import http from "node:http";
import https from "node:https";
import { randomBytes } from "node:crypto";
import { spawnSync } from "node:child_process";

const COMPONENT = process.env.OBS_COMPONENT || "unknown";
const ENVIRONMENT = process.env.OBS_ENV || "devnet";
const ENTRY_OK = !process.env.OBS_ENTRY_MATCH || new RegExp(process.env.OBS_ENTRY_MATCH).test(String(process.argv[1] ?? ""));

/** parse a DSN string into the pieces we need; null when it is not usable. http is accepted for loopback only (tests). */
export function parseDsn(text) {
  let u;
  try { u = new URL(String(text).trim()); } catch { return null; }
  const loop = u.hostname === "127.0.0.1" || u.hostname === "localhost" || u.hostname === "[::1]";
  if (!(u.protocol === "https:" || (u.protocol === "http:" && loop))) return null;
  const project = u.pathname.replace(/\//g, "");
  if (!u.username || !/^\d+$/.test(project)) return null;
  return { key: u.username, url: `${u.protocol}//${u.host}/api/${project}/envelope/` };
}

function readDsn() {
  const f = (process.env.SENTRY_DSN_FILE ?? "").trim();
  if (!f) return null;
  let t;
  try { t = fs.readFileSync(f, "utf8").split("\n")[0]; } catch { process.stderr.write("obs: inert (SENTRY_DSN_FILE is not readable)\n"); return null; }
  const d = parseDsn(t);
  if (!d) process.stderr.write("obs: inert (SENTRY_DSN_FILE does not hold a usable DSN)\n");
  return d;
}

const dsn = ENTRY_OK && !globalThis.__percObs ? readDsn() : null;
if (dsn) { globalThis.__percObs = true; start(dsn); }

function start(dsn) {
  const sha = (process.env.OBS_RELEASE_SHA || "unknown").slice(0, 40);
  const release = process.env.OBS_RELEASE || `percolator-${COMPONENT}@${sha}`;
  const role = process.env.LEAN_ROLE;
  const baseTags = { component: COMPONENT, network: ENVIRONMENT, sha, pid: String(process.pid), ...(role ? { role } : {}) };
  const authHeader = `Sentry sentry_version=7, sentry_key=${dsn.key}, sentry_client=percolator-obs/1`;

  // ---- scrubbing (messages, urls, stack text) -------------------------------------------------------------------------------------------
  // 1. the literal urls this process was configured with (the keyed RPC url is in the env of the service, see entry.sh): the whole url, its path+query, every path segment and
  //    query value of 6+ characters. 2. patterns for urls and tokens that were not configured here.
  const literals = new Set();
  const addUrl = (u) => {
    const t = String(u ?? "").trim(); if (t.length < 8 || t === "off") return;
    try { const x = new URL(t);
      if (x.pathname === "/" && !x.search && !x.username && !x.password) return;   // a bare public host (https://api.devnet.solana.com) is not a secret
      literals.add(t);
      if (x.password) literals.add(x.password); if (x.username) literals.add(x.username); const pq = x.pathname + x.search; if (pq.length > 3) literals.add(pq);
      for (const seg of x.pathname.split("/")) if (seg.length >= 6) literals.add(seg);
      for (const [, v] of x.searchParams) if (v.length >= 6) literals.add(v); } catch { literals.add(t); /* not a url: the whole string is redacted */ }
  };
  for (const [k, v] of Object.entries(process.env)) if (/(^|_)(RPC|URL|URLS|ENDPOINT|FALLBACKS?|UPSTREAMS?)(_|$)/i.test(k) && !/_FILE$/.test(k)) for (const u of String(v ?? "").split(/[,;|\s]+/)) addUrl(u.split(";")[0]);
  const literalList = [...literals].sort((a, b) => b.length - a.length);
  const scrub = (s) => {
    let t = String(s);
    for (const l of literalList) if (t.includes(l)) t = t.split(l).join("***");
    return t
      .replace(/((?:api[-_]?key|apikey|token|secret|password|auth)=)[^&\s"')]+/gi, "$1***")
      .replace(/\b((?:https?|wss?):\/\/[^\s"'\/@]+)((?:\/[^\s"')?#\/]*)*)/gi, (_m, host, path) => host + path.replace(/\/[A-Za-z0-9_\-.:~%]{16,}/g, "/***"))
      .replace(/(hooks\.slack\.com\/services\/)[A-Za-z0-9\/]+/gi, "$1***")
      .replace(/(api\.telegram\.org\/bot)[^\s\/"')]+/gi, "$1***")
      .replace(/(Bearer\s+)[A-Za-z0-9._\-]{12,}/gi, "$1***")
      .replace(/(discord(?:app)?\.com\/api\/webhooks\/)\d+\/[A-Za-z0-9_\-]+/gi, "$1***")
      .replace(/\b(?:https?|wss?):\/\/[^\s"'@/]+@[^\s"')]+/g, "<url-with-credentials>");
  };
  const scrubDeep = (o, d = 0) => {
    if (d > 6 || o == null) return o;
    if (typeof o === "string") return scrub(o).slice(0, 4000);
    if (Array.isArray(o)) return o.slice(0, 50).map((x) => scrubDeep(x, d + 1));
    if (typeof o === "object") { const r = {}; for (const [k, v] of Object.entries(o)) r[k] = /secret|token|password|authorization|cookie|private|keypair|key$/i.test(k) ? "***" : scrubDeep(v, d + 1); return r; }
    return o;
  };

  // ---- transport: async fetch-style request normally, one blocking child while the process is dying -------------------------------------
  const body = (ev) => { const id = ev.event_id; return `${JSON.stringify({ event_id: id, sent_at: new Date().toISOString() })}\n${JSON.stringify({ type: "event" })}\n${JSON.stringify(scrubDeep(ev))}\n`; };
  const post = (text) => new Promise((resolve) => {
    try {
      const u = new URL(dsn.url);
      const req = (u.protocol === "https:" ? https : http).request(u, { method: "POST", timeout: 4000, headers: { "content-type": "application/x-sentry-envelope", "x-sentry-auth": authHeader } }, (res) => { res.resume(); res.on("end", resolve); res.on("error", resolve); });
      req.on("timeout", () => req.destroy()); req.on("error", () => resolve());
      req.end(text);
    } catch { resolve(); }
  });
  // The blocking sender (a child node) gets its target and payloads on stdin, never in argv: a process list must not show the key. Its environment is only PATH: it must
  // not load this module again (no NODE_OPTIONS) and must not carry the service's env.
  const CHILD = 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const j=JSON.parse(s),u=new URL(j.url),m=u.protocol==="https:"?require("https"):require("http");let n=j.bodies.length;const done=()=>{if(--n<=0)process.exit(0)};if(!n)process.exit(0);for(const b of j.bodies){const r=m.request(u,{method:"POST",timeout:3000,headers:j.headers},x=>{x.resume();x.on("end",done)});r.on("error",done);r.on("timeout",()=>r.destroy());r.end(b)}})';
  const headers = { "content-type": "application/x-sentry-envelope", "x-sentry-auth": authHeader };
  const sendSync = (texts) => { if (!texts.length) return; try { spawnSync(process.execPath, ["-e", CHILD], { input: JSON.stringify({ url: dsn.url, headers, bodies: texts }), timeout: 4000, env: { PATH: process.env.PATH ?? "" }, stdio: ["pipe", "ignore", "ignore"] }); } catch { /* best effort */ } };
  // unsent = events whose request has not finished. When the process ends (process.exit(), a crash, SIGTERM handlers calling exit) they go out in ONE blocking child, bounded at 4 s:
  // a service that logs FATAL and calls process.exit(1) is reported, and its exit code is the same.
  const unsent = new Map();
  let seq = 0;
  const flushSync = () => { const t = [...unsent.values()]; unsent.clear(); sendSync(t); };
  const pending = new Set();
  const send = (ev, sync) => {
    const text = body(ev), id = ++seq;
    if (sync) { unsent.set(id, text); flushSync(); return; }
    unsent.set(id, text);
    const p = post(text).then(() => unsent.delete(id)).finally(() => pending.delete(p)); pending.add(p);
  };
  process.on("exit", flushSync);
  const eventId = () => randomBytes(16).toString("hex");
  const parseFrames = (stack) => String(stack ?? "").split("\n").map((l) => /^\s*at (?:(.*?) \()?(.*?):(\d+):(\d+)\)?$/.exec(l)).filter(Boolean)
    .map((m) => ({ function: m[1] || "<anonymous>", filename: m[2], lineno: +m[3], colno: +m[4], in_app: !m[2].includes("node_modules") && !m[2].startsWith("node:") })).reverse();
  const mk = (level, fingerprint, extra) => ({ event_id: eventId(), timestamp: Date.now() / 1000, platform: "node", level, release, environment: ENVIRONMENT, server_name: os.hostname(), tags: { ...baseTags, ...(extra?.tags ?? {}) }, fingerprint: [fingerprint], ...(extra?.rest ?? {}) });
  const exceptionOf = (e, handled) => ({ exception: { values: [{ type: e.name, value: scrub(e.message).slice(0, 1000), mechanism: { type: handled ? "generic" : "onuncaughtexception", handled }, stacktrace: { frames: parseFrames(e.stack) } }] } });

  // ---- rate limiting ----------------------------------------------------------------------------------------------------------------------
  const BURST = Number(process.env.OBS_THROTTLE_BURST ?? 3), WIN = Number(process.env.OBS_THROTTLE_WINDOW_MS ?? 600_000), GMAX = Number(process.env.OBS_GLOBAL_MAX ?? 30);
  const seen = new Map(); let gCount = 0, gStart = Date.now(), dropped = 0;
  const norm = (m) => scrub(m).replace(/[1-9A-HJ-NP-Za-km-z]{32,}/g, "<b58>").replace(/0x[0-9a-f]+/gi, "<hex>").replace(/\d+/g, "N").replace(/\s+/g, " ").slice(0, 160);
  const allow = (key) => {
    const now = Date.now();
    if (now - gStart > WIN) { gStart = now; gCount = 0; }
    const e = seen.get(key); if (!e || now - e.t > WIN) seen.set(key, { t: now, n: 1 }); else if (++e.n > BURST) { dropped++; return false; }
    if (seen.size > 500) for (const [k, v] of seen) if (now - v.t > WIN) seen.delete(k);
    if (++gCount > GMAX) { dropped++; return false; }
    return true;
  };
  const sigTag = (m) => { const x = /\b[1-9A-HJ-NP-Za-km-z]{86,88}\b/.exec(m); return x ? x[0] : undefined; };
  const report = (level, text, err, fp) => {
    const msg = scrub(text);
    const f = fp ?? norm(msg);
    if (!allow(f)) return;
    const tags = {}; const tx = sigTag(text); if (tx) tags.tx_sig = tx;
    const rest = err instanceof Error ? exceptionOf(err, true) : { message: { formatted: msg.slice(0, 1000) } };
    if (dropped) { rest.extra = { dropped_since_last: dropped }; dropped = 0; }
    send(mk(level, f, { tags, rest }));
  };

  // ---- process-level hooks (observe only) -------------------------------------------------------------------------------------------------
  process.on("uncaughtExceptionMonitor", (err) => {
    const e = err instanceof Error ? err : new Error(String(err));
    if (process.listenerCount("uncaughtException") === 0) { send(mk("fatal", norm(`fatal ${e.name} ${e.message}`), { tags: { fatal: "true" }, rest: exceptionOf(e, false) }), true); return; }
    report("fatal", e.message, e, norm(`uncaught ${e.name} ${e.message}`));
  });
  process.on("unhandledRejection", (reason) => {
    const e = reason instanceof Error ? reason : new Error(String(reason));
    report("error", e.message, e, norm(`unhandledRejection ${e.message}`));
    // our listener must not turn Node's default (crash) into "ignored": when nobody else listens, re-raise it as the uncaught exception it would have been
    if (process.listenerCount("unhandledRejection") === 1) throw e;
  });
  // console.error and ALARM / FATAL lines: what the services use instead of throwing
  const origErr = console.error.bind(console), origLog = console.log.bind(console);
  const fmt = (a) => a.map((x) => (x instanceof Error ? (x.stack ?? x.message) : typeof x === "string" ? x : (() => { try { return JSON.stringify(x); } catch { return String(x); } })())).join(" ");
  console.error = (...a) => { origErr(...a); try { report("error", fmt(a).slice(0, 2000), a.find((x) => x instanceof Error)); } catch { /* never break logging */ } };
  console.log = (...a) => { origLog(...a); try { if (typeof a[0] === "string" && /\b(ALARM|FATAL)\b/.test(a[0])) report("error", fmt(a).slice(0, 2000)); } catch { /* ignore */ } };

  // started marker: restarts and crash loops show up as a count
  if (process.env.OBS_START_MARKER !== "0") send(mk("info", "obs-started", { rest: { message: { formatted: `obs: ${COMPONENT} started (${release}, ${ENVIRONMENT})` } } }));
  let flushed = false;
  process.on("beforeExit", () => { if (flushed || pending.size === 0) return; flushed = true; void Promise.race([Promise.allSettled([...pending]), new Promise((r) => setTimeout(r, 1500).unref())]); });
}
