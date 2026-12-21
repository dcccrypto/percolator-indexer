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
/** every text that leaves the process (logs, /health, 500 bodies, FATAL) goes through this: a key in a url (query or path segment of a long token) is masked */
const red = (l: string) => l.replace(/api-key=[^&\s"']+/gi, "api-key=***").replace(/https?:\/\/[^\s"']*/gi, (u) => { try { const x = new URL(u); return `${x.origin}${x.pathname.length > 24 ? "/***" : x.pathname}${x.search ? "?***" : ""}`; } catch { return "url"; } });
const log = (l: string) => console.log(`${new Date().toISOString()} ${red(l)}`);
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
  for (const u of urls) { // EVERY endpoint must be devnet (a fallback that answered for another cluster would corrupt the history)
    const g = await resilientRpc([u])("getGenesisHash", []);
    if (g !== "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG" || (stack.genesisHash && g !== stack.genesisHash)) throw new Error("an RPC endpoint is not the stack's devnet cluster: refusing");
  }
  const id = (k: string) => stack.programs[k].id as string;
  const programs = programsFromJson({ core: id("percolator"), vault: id("percolator_vault"), insurance: id("insurance_module"), reward: id("reward_module"), riskController: id("risk_controller"), launcher: id("launcher"), feedRelay: id("feed_relay") });
  const sources = [stack.dex, id("launcher"), id("risk_controller")];
  const deps = store.deps();
  let lastPass = 0, lastSlot = 0, passes = 0, lastErr = "", behind = false;
  const failures = new Map<string, number>(); // signature -> consecutive passes that could not fetch it
  const MAX_FETCH_FAILS = Number(process.env.LEAN_MAX_FETCH_FAILS ?? 20);
  const loop = async () => {
    for (;;) {
      try {
        const first = store.getMeta("backfilled") === null, full = first || behind; // behind: the last pass was cut short, so older unseen signatures may sit under seen ones
        // oldest first; the pass STOPS at the first transaction it cannot fetch (nothing newer is recorded ahead of it) and retries it next pass
        const r = await ingestLean({ rpc, programs, sourceAddresses: sources, limit: full ? 1000 : 100, maxPages: full ? Number(process.env.LEAN_BACKFILL_PAGES ?? 300) : 40, pageToEnd: full, deps, headState: true, stopOnFetchError: true,
          skip: (s) => store.seen(s), onFailedOnChain: (sig, slot) => store.markSeen(sig, slot), onDecoded: (d, info) => { store.markSeen(info.signature, info.slot); failures.delete(info.signature); lastSlot = Math.max(lastSlot, info.slot); } });
        behind = r.truncated && !full;
        if (first && !r.fetchErrors.length && !r.truncated) store.setMeta("backfilled", new Date().toISOString());
        lastPass = Date.now(); passes++; lastErr = "";
        if (r.fetchErrors.length) {
          const f = r.fetchErrors[0], n = (failures.get(f.signature) ?? 0) + 1; failures.set(f.signature, n);
          lastErr = `cannot fetch ${f.signature.slice(0, 12)}… (${n}/${MAX_FETCH_FAILS}): ${f.error.slice(0, 120)}`;
          if (n >= MAX_FETCH_FAILS) { store.markSeen(f.signature, 0); store.setMeta(`skipped:${f.signature}`, f.error.slice(0, 200)); failures.delete(f.signature); log(`ALARM gave up on ${f.signature} after ${n} passes: ${f.error.slice(0, 120)}`); }
        }
        if (r.signatures.length) log(`pass ${passes}: ${r.signatures.length} new signature(s), trades ${r.trades} markets ${r.markets} events ${r.events} unresolved ${r.unresolved.length} fetchErrors ${r.fetchErrors.length}${r.truncated ? " TRUNCATED (more history than one pass reads: catching up)" : ""}`);
      } catch (e) { lastErr = red(String((e as Error).message ?? e)).slice(0, 200); log(`pass failed: ${lastErr}`); }
      await sleep(behind ? 1000 : pollMs);
    }
  };
  const json = (res: http.ServerResponse, code: number, body: unknown) => { res.writeHead(code, { "content-type": "application/json", "access-control-allow-origin": "*", "cache-control": "no-store" }); res.end(JSON.stringify(body)); };
  http.createServer((req, res) => {
    try {
      const u = new URL(req.url ?? "/", "http://x"), q = u.searchParams, limit = Math.min(Math.max(Math.floor(Number(q.get("limit") ?? 100)) || 100, 1), 1000);
      if (u.pathname === "/health") { const age = lastPass ? Math.round((Date.now() - lastPass) / 1000) : null, ok = age !== null && age < 300; return json(res, ok ? 200 : 503, { ok, status: ok ? (behind ? "catching-up" : "ok") : "stale", behind, lastPassAgeSec: age, passes, lastError: lastErr, newestSlot: lastSlot, counts: store.counts(), skippedSignatures: store.skipped(), backfilled: store.getMeta("backfilled") }); }
      if (u.pathname === "/lean/trades") return json(res, 200, { trades: store.trades({ trader: q.get("trader") ?? undefined, market: q.get("market") ?? undefined, limit }) });
      if (u.pathname === "/lean/markets") return json(res, 200, { markets: store.markets(limit) });
      if (u.pathname === "/lean/events") return json(res, 200, { events: store.events({ actor: q.get("actor") ?? undefined, market: q.get("market") ?? undefined, kind: q.get("kind") ?? undefined, limit }) });
      json(res, 404, { error: "not found" });
    } catch (e) { json(res, 500, { error: red(String((e as Error).message ?? e)).slice(0, 200) }); }
  }).listen(port, host, () => log(`lean indexer on http://${host}:${port}  sources ${sources.map((s) => s.slice(0, 6)).join(",")}  endpoints ${urls.length}`));
  void loop();
}
main().catch((e) => { console.error(`FATAL ${red(String(e?.message ?? e)).slice(0, 300)}`); process.exit(1); });
