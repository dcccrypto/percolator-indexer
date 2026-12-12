// fwd.mjs <outdir>: two local servers for the ingest-lag run. REPORT ONLY, devnet read-only.
//  - PROXY_PORT: /rest/v1 -> local PostgREST (so supabase-js talks to the scratch DB).
//  - RPC_PORT: JSON-RPC forwarder to public devnet. Refuses any non-get* method. Logs one JSONL line per HTTP request
//    (t, methods, status, upstream ms) to <outdir>/rpc.jsonl and every (signature, slot, blockTime) it sees in a
//    getSignaturesForAddress / getTransaction response to <outdir>/sigtimes.jsonl. Nothing is retried or added.
import http from "node:http";
import { appendFileSync } from "node:fs";

const out = process.argv[2];
const env = process.env;
const UP = env.UPSTREAM;

const proxy = http.createServer((req, res) => {
  const path = (req.url ?? "/").replace(/^\/rest\/v1/, "") || "/";
  const up = http.request({ host: "127.0.0.1", port: Number(env.PREST_PORT), path, method: req.method, headers: { ...req.headers, host: `127.0.0.1:${env.PREST_PORT}` } }, (r) => {
    res.writeHead(r.statusCode ?? 502, r.headers);
    r.pipe(res);
  });
  up.on("error", () => { res.writeHead(502); res.end(); });
  req.pipe(up);
});
proxy.keepAliveTimeout = 60_000;
proxy.listen(Number(env.PROXY_PORT), "127.0.0.1");

const log = (f, o) => appendFileSync(`${out}/${f}`, JSON.stringify(o) + "\n");

const rpc = http.createServer(async (req, res) => {
  const chunks = [];
  for await (const c of req) chunks.push(c);
  const body = Buffer.concat(chunks).toString("utf8");
  let parsed;
  try { parsed = JSON.parse(body); } catch { res.writeHead(400); res.end(); return; }
  const els = Array.isArray(parsed) ? parsed : [parsed];
  const methods = els.map((e) => e?.method);
  const t = Date.now();
  if (methods.some((m) => typeof m !== "string" || !m.startsWith("get"))) {
    log("rpc.jsonl", { t, methods, status: 403, ms: 0, refused: true });
    res.writeHead(403); res.end(); return;
  }
  try {
    const r = await fetch(UP, { method: "POST", headers: { "content-type": "application/json" }, body, signal: AbortSignal.timeout(120_000) });
    const text = await r.text();
    const ms = Date.now() - t;
    log("rpc.jsonl", { t, methods, n: els.length, status: r.status, ms, bytes: text.length });
    if (r.status === 200) {
      try {
        const j = JSON.parse(text);
        const rs = Array.isArray(j) ? j : [j];
        rs.forEach((x, i) => {
          const m = methods[i] ?? methods[0];
          if (m === "getSignaturesForAddress" && Array.isArray(x?.result)) {
            for (const s of x.result) log("sigtimes.jsonl", { seen: t, via: "gSFA", sig: s.signature, slot: s.slot, bt: s.blockTime, err: s.err != null, addr: els[i]?.params?.[0] });
          } else if ((m === "getTransaction" || m === "getParsedTransaction") && x?.result) {
            const sig = x.result.transaction?.signatures?.[0];
            log("sigtimes.jsonl", { seen: t, via: "gTx", sig, slot: x.result.slot, bt: x.result.blockTime });
          }
        });
      } catch {}
    }
    res.writeHead(r.status, { "content-type": "application/json" });
    res.end(text);
  } catch (err) {
    log("rpc.jsonl", { t, methods, status: "fetch-error", ms: Date.now() - t, err: String(err?.name ?? err) });
    res.writeHead(502); res.end();
  }
});
rpc.keepAliveTimeout = 60_000;
rpc.listen(Number(env.RPC_PORT), "127.0.0.1");
console.log("fwd up");
