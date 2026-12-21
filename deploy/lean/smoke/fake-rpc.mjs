// Minimal JSON-RPC stub for the image smoke test: answers getGenesisHash with GENESIS (so the pusher / indexer pass their startup cluster check), every other method with an error.
import http from "node:http";
const port = Number(process.argv[2] ?? 18899), genesis = process.argv[3] ?? "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG";
http.createServer((req, res) => {
  let b = ""; req.on("data", (c) => (b += c)); req.on("end", () => {
    let id = 1, m = ""; try { const j = JSON.parse(b); id = j.id; m = j.method; } catch {}
    console.log("rpc " + req.method + " " + m);
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(m === "getGenesisHash" ? { jsonrpc: "2.0", id, result: genesis } : { jsonrpc: "2.0", id, error: { code: -32601, message: "smoke stub: " + m } }));
  });
}).listen(port, "127.0.0.1", () => console.log("fake-rpc on " + port));
