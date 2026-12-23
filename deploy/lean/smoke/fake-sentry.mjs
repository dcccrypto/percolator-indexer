// Minimal Sentry stand-in for the image smoke test: records one line per envelope as "<auth key present?> <event messages / exception values>" in the file given as argv[3].
import http from "node:http";
import fs from "node:fs";
const port = Number(process.argv[2] ?? 18900), out = process.argv[3] ?? "/tmp/fake-sentry.log";
http.createServer((req, res) => {
  let b = ""; req.on("data", (c) => (b += c)); req.on("end", () => {
    if (!req.headers["x-sentry-auth"]) { res.end("ok"); return; }   // a readiness probe, not an event
    fs.appendFileSync(out + ".raw", b + "\n");   // the whole payload, for the secret scan
    let what = "?"; try { const ev = JSON.parse(b.trim().split("\n")[2]); what = `${ev.level} ${ev.message?.formatted ?? ev.exception?.values?.[0]?.value ?? ""} tags=${JSON.stringify(ev.tags)}`; } catch {}
    fs.appendFileSync(out, `key=${/sentry_key=smokekey/.test(req.headers["x-sentry-auth"] ?? "") ? "ok" : "MISSING"} path=${req.url} ${what}\n`);
    res.end("{}");
  });
}).on("error", (e) => { console.error("fake-sentry: " + e.message); process.exit(1); }).listen(port, "127.0.0.1");
