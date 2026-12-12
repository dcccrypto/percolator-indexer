// fwd.mjs <port> <statsFile>: counting JSON-RPC forwarder to public devnet. Read-only: refuses any method not starting
// with "get". Counts per method x HTTP status (and JSON-RPC error codes), writes stats every 10 s. No secrets involved.
import http from "node:http";
import { writeFileSync } from "node:fs";
const PORT = Number(process.argv[2]);
const OUT = process.argv[3];
const UP = "https://api.devnet.solana.com";
const stats = { started: Date.now(), byMethod: {}, rpcErr: {}, sigsRequested: 0 };
const bump = (o, k) => { o[k] = (o[k] ?? 0) + 1; };
http.createServer((req, res) => {
  let body = "";
  req.on("data", (c) => (body += c));
  req.on("end", async () => {
    let calls;
    try { const j = JSON.parse(body); calls = Array.isArray(j) ? j : [j]; } catch { res.writeHead(400); return res.end(); }
    if (calls.some((c) => typeof c.method !== "string" || !c.method.startsWith("get"))) { res.writeHead(403); return res.end("read-only"); }
    const key = calls.length > 1 ? `batch:${calls[0].method}` : calls[0].method;
    for (const c of calls) if (c.method === "getTransaction") stats.sigsRequested++;
    try {
      const r = await fetch(UP, { method: "POST", headers: { "content-type": "application/json" }, body });
      const txt = await r.text();
      bump((stats.byMethod[key] ??= {}), String(r.status));
      if (r.ok) {
        try {
          const j = JSON.parse(txt);
          for (const x of Array.isArray(j) ? j : [j]) {
            if (x.error) bump(stats.rpcErr, `${key}:${x.error.code}`);
            else if (x.result === null && calls[0].method === "getTransaction") bump(stats.rpcErr, `${key}:null`);
          }
        } catch { bump(stats.rpcErr, `${key}:badjson`); }
      }
      res.writeHead(r.status, { "content-type": r.headers.get("content-type") ?? "application/json" });
      res.end(txt);
    } catch (e) {
      bump((stats.byMethod[key] ??= {}), "neterr");
      res.writeHead(502); res.end(String(e));
    }
  });
}).listen(PORT, "127.0.0.1");
setInterval(() => writeFileSync(OUT, JSON.stringify({ ...stats, now: Date.now() }, null, 1)), 10_000);
