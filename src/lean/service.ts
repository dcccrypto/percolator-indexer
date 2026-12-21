/**
 * Self-hosted Lean indexer for a devnet stack: polls the stack's Dex account + Launcher + RiskController programs, decodes with decode.ts, stores in SQLite
 * (local-store.ts) and serves the history over HTTP. Read-only on chain.
 *
 *   tsx src/lean/service.ts --stack <public stack manifest json> --db <file.sqlite> [--port 8791] [--poll-ms 30000]
 *   env: LEAN_RPC_URL (default https://api.devnet.solana.com), LEAN_RPC_FALLBACKS (comma list), LEAN_RPC_FALLBACK_FILE (file with one more url, never logged)
 *
 * HTTP (JSON, CORS open: it serves public devnet chain data; bind 127.0.0.1 unless you mean otherwise, LEAN_INDEXER_HOST):
 *   GET /health                       { ok, status, lastPass, lagSlots, counts }   503 when the poll loop has not completed a pass for 5 min
 *   GET /lean/trades?trader=&market=&limit=      newest first
 *   GET /lean/markets?limit=
 *   GET /lean/events?actor=&market=&kind=&limit=
 */
import fs from "node:fs";
import http from "node:http";
import { ingestLean, httpRpc, programsFromJson, type RpcCall } from "./ingest.js";
import { LocalLeanStore } from "./local-store.js";

const arg = (n: string, d?: string) => { const i = process.argv.indexOf(n); return i > 0 && process.argv[i + 1] ? process.argv[i + 1] : d; };
const log = (l: string) => console.log(`${new Date().toISOString()} ${l.replace(/api-key=[^&\s"']+/gi, "api-key=***")}`);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** JSON-RPC over the endpoint list: retry 429 / 5xx with backoff (Retry-After honoured), then the next endpoint */
function resilientRpc(urls: string[]): RpcCall {
  const calls = urls.map((u) => httpRpc(u));
  return async (method, params) => {
    let last: unknown;
    for (let a = 0; a < 8; a++) {
      const k = a % calls.length;
      try { return await calls[k](method, params); } catch (e) { last = e; await sleep(Math.min(10_000, 500 * 2 ** Math.min(a, 5)) + Math.random() * 300); }
    }
    throw last;
  };
}

async function main() {
  const stack = JSON.parse(fs.readFileSync(arg("--stack")!, "utf8"));
  const store = new LocalLeanStore(arg("--db")!);
  const port = Number(arg("--port", "8791")), host = process.env.LEAN_INDEXER_HOST ?? "127.0.0.1", pollMs = Number(arg("--poll-ms", "30000"));
  const urls = [process.env.LEAN_RPC_URL ?? "https://api.devnet.solana.com", ...(process.env.LEAN_RPC_FALLBACKS ?? "https://devnet.rpcpool.com").split(",").map((s) => s.trim()).filter(Boolean)];
  if (process.env.LEAN_RPC_FALLBACK_FILE && fs.existsSync(process.env.LEAN_RPC_FALLBACK_FILE)) urls.push(fs.readFileSync(process.env.LEAN_RPC_FALLBACK_FILE, "utf8").split("\n")[0].trim());
  const rpc = resilientRpc(urls);
  const gen = await rpc("getGenesisHash", []);
  if (stack.genesisHash && gen !== stack.genesisHash) throw new Error("genesis hash differs from the stack manifest: refusing");
  if (gen !== "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG") throw new Error("not devnet: refusing");
  const id = (k: string) => stack.programs[k].id as string;
  const programs = programsFromJson({ core: id("percolator"), vault: id("percolator_vault"), insurance: id("insurance_module"), reward: id("reward_module"), riskController: id("risk_controller"), launcher: id("launcher"), feedRelay: id("feed_relay") });
  const sources = [stack.dex, id("launcher"), id("risk_controller")];
  const deps = store.deps();
  let lastPass = 0, lastSlot = 0, passes = 0, lastErr = "";
  const backfillPages = Number(process.env.LEAN_BACKFILL_PAGES ?? 30);
  const loop = async () => {
    for (;;) {
      try {
        const first = store.getMeta("backfilled") === null;
        const r = await ingestLean({ rpc, programs, sourceAddresses: sources, limit: first ? 1000 : 100, maxPages: first ? backfillPages : 2, deps, headState: true,
          skip: (s) => store.seen(s), onDecoded: (d, info) => { store.markSeen(info.signature, info.slot); lastSlot = Math.max(lastSlot, info.slot); } });
        if (first && !r.fetchErrors.length) store.setMeta("backfilled", new Date().toISOString());
        lastPass = Date.now(); passes++; lastErr = r.fetchErrors.length ? `${r.fetchErrors.length} fetch error(s), retried next pass: ${r.fetchErrors[0].error.slice(0, 120)}` : "";
        if (r.signatures.length) log(`pass ${passes}: ${r.signatures.length} new signature(s), trades ${r.trades} markets ${r.markets} events ${r.events} unresolved ${r.unresolved.length} fetchErrors ${r.fetchErrors.length}`);
      } catch (e) { lastErr = String((e as Error).message ?? e).slice(0, 200); log(`pass failed: ${lastErr}`); }
      await sleep(pollMs);
    }
  };
  const json = (res: http.ServerResponse, code: number, body: unknown) => { res.writeHead(code, { "content-type": "application/json", "access-control-allow-origin": "*", "cache-control": "no-store" }); res.end(JSON.stringify(body)); };
  http.createServer((req, res) => {
    try {
      const u = new URL(req.url ?? "/", "http://x"), q = u.searchParams, limit = Math.min(Math.max(Number(q.get("limit") ?? 100) || 100, 1), 1000);
      if (u.pathname === "/health") { const age = lastPass ? Math.round((Date.now() - lastPass) / 1000) : null, ok = age !== null && age < 300; return json(res, ok ? 200 : 503, { ok, status: ok ? "ok" : "stale", lastPassAgeSec: age, passes, lastError: lastErr, newestSlot: lastSlot, counts: store.counts(), backfilled: store.getMeta("backfilled") }); }
      if (u.pathname === "/lean/trades") return json(res, 200, { trades: store.trades({ trader: q.get("trader") ?? undefined, market: q.get("market") ?? undefined, limit }) });
      if (u.pathname === "/lean/markets") return json(res, 200, { markets: store.markets(limit) });
      if (u.pathname === "/lean/events") return json(res, 200, { events: store.events({ actor: q.get("actor") ?? undefined, market: q.get("market") ?? undefined, kind: q.get("kind") ?? undefined, limit }) });
      json(res, 404, { error: "not found" });
    } catch (e) { json(res, 500, { error: String((e as Error).message ?? e).slice(0, 200) }); }
  }).listen(port, host, () => log(`lean indexer on http://${host}:${port}  sources ${sources.map((s) => s.slice(0, 6)).join(",")}  endpoints ${urls.length}`));
  void loop();
}
main().catch((e) => { console.error(`FATAL ${String(e?.message ?? e).slice(0, 300)}`); process.exit(1); });
