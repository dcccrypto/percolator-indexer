// restproxy.mjs <port> <prestPort>: strips supabase-js's /rest/v1 prefix and forwards to a local PostgREST.
// Counts requests to skipped_signatures by status into <port>.stats.json next to this process's cwd.
import http from "node:http";
const [PORT, PREST] = process.argv.slice(2).map(Number);
http.createServer((req, res) => {
  const path = req.url.replace(/^\/rest\/v1/, "") || "/";
  const up = http.request({ host: "127.0.0.1", port: PREST, method: req.method, path, headers: { ...req.headers, host: `127.0.0.1:${PREST}` } }, (r) => {
    if (path.startsWith("/skipped_signatures")) console.log(JSON.stringify({ t: Date.now(), m: req.method, path, status: r.statusCode }));
    res.writeHead(r.statusCode, r.headers);
    r.pipe(res);
  });
  up.on("error", (e) => { res.writeHead(502); res.end(String(e)); });
  req.pipe(up);
}).listen(PORT, "127.0.0.1");
