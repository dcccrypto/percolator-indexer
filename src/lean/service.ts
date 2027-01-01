/**
 * Self-hosted Lean indexer for a Lean stack (devnet or mainnet-beta, chosen by the stack manifest + LEAN_CLUSTER, see config.ts): polls the stack's Dex account + Launcher + RiskController + vault + insurance programs, decodes with decode.ts, stores in SQLite
 * (local-store.ts) and serves the history over HTTP. Read-only on chain.
 *
 *   tsx src/lean/service.ts --stack <public stack manifest json> --db <file.sqlite> [--port 8791] [--poll-ms 30000]
 *   env: LEAN_CLUSTER (devnet | mainnet-beta; required for mainnet-beta, must match the manifest), LEAN_RPC_URL (devnet default https://api.devnet.solana.com; REQUIRED on mainnet-beta),
 *        LEAN_RPC_FALLBACKS (comma list, `off` = none), LEAN_RPC_FALLBACK_FILE (file with one more url, never logged), LEAN_INDEXER_CORS_ORIGINS (devnet default *, mainnet-beta default none)
 *
 * HTTP (JSON; it serves public chain data; bind 127.0.0.1 unless you mean otherwise, LEAN_INDEXER_HOST):
 *   GET /health                       { ok, status (ok | catching-up | degraded | stale), behind, lastPassAgeSec, lastProgressAgeSec, passes, lastError, newestSlot, counts, skippedSignatures, unlistedSignatures, backfilled }   503 only when there was neither a finished pass nor any progress for 5 min (a long first catch-up stays 200, status catching-up); ok only with a recent clean pass over every listing and nothing waited for through more than two of them; unlistedSignatures = known ones that the node does not list, marked and gone on from; degraded for the day after a transaction or a listing was given up on
 *   GET /ready                        { ready, reasons[], ...same fields }   200 only when status is ok, the last pass is under 2 min old and the live feed is not down (apps wait for this; probes use /health)
 *   GET /lean/trades?trader=&market=&limit=      newest first
 *   GET /lean/markets?limit=&since=     since = unix ms: only rows written after it (compare with a row's `indexedAt`)
 *   rewrite-v1 only (marketData.ts; live loop in live.ts, LEAN_WS_URL = websocket url, `off` = none, default the RPC url):
 *   GET /lean/market-stats              all markets, cacheable 5 s
 *   GET /lean/candles?market=&secs=60|300|900|3600|14400|86400&before=<unix ms>
 *   GET /lean/events?actor=&market=&kind=&limit=
 */
import fs from "node:fs";
import http from "node:http";
import { programsFromJson } from "./ingest.js";
import { Indexer, websocketUrl, type SocketLike } from "./live.js";
import { MarketData } from "./marketData.js";
import { createApi } from "./api.js";
import { RW_MARKET_SIZE, RwMktOff } from "./layout.js";
import { addScrubs, red, resilientRpc } from "./rpc-util.js";
import { LocalLeanStore } from "./local-store.js";
import { Progress } from "./health.js";
import { bindStoreCluster, bindStoreDex, bindStoreRules, programsOf, resolveLeanConfig } from "./config.js";

const arg = (n: string, d?: string) => { const i = process.argv.indexOf(n); return i > 0 && process.argv[i + 1] ? process.argv[i + 1] : d; };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const log = (l: string) => console.log(`${new Date().toISOString()} ${red(l)}`);

async function main() {
  const stack = JSON.parse(fs.readFileSync(arg("--stack")!, "utf8"));
  const cfg = resolveLeanConfig(stack, process.env, (f) => (fs.existsSync(f) ? fs.readFileSync(f, "utf8") : null)); // before the database file is opened and before any RPC call
  const { programs: programIds, sources, dex, relayKUnitsFromSlot, coreRules, oracle, manifestMarkets, matcherCtxs } = programsOf(stack, process.env);
  const programs = programsFromJson({ ...programIds, dex, relayKUnitsFromSlot, coreRules }); // dex: Core instructions of another Dex that merely name this one are not recorded (audit I-1)
  const port = Number(arg("--port", "8791")), host = process.env.LEAN_INDEXER_HOST ?? "127.0.0.1", pollMs = Number(arg("--poll-ms", "30000"));
  const urls = cfg.urls;
  urls.forEach(addScrubs);
  const live: string[] = [];
  for (const u of urls) { // EVERY reachable endpoint must be the stack's cluster (a fallback that answered for another cluster would corrupt the history); an unreachable one is dropped, not fatal
    let g: unknown;
    try { g = await resilientRpc([u])("getGenesisHash", []); } catch (e) { log(`endpoint dropped at startup (unreachable): ${red(String((e as Error).message ?? e)).slice(0, 100)}`); continue; }
    if (g !== cfg.genesis) throw new Error(`an RPC endpoint is not the stack's ${cfg.cluster} cluster: refusing`);
    live.push(u);
  }
  if (!live.length) throw new Error("no RPC endpoint answered: cannot start");
  const store = new LocalLeanStore(arg("--db")!); // opened only after config AND every reachable endpoint passed the cluster check: a mis-pointed run leaves no database file behind
  bindStoreCluster(store, cfg);
  bindStoreDex(store, dex); // a store that holds another dex's rows is refused (plain message), before any pass
  bindStoreRules(store, cfg.coreRules);
  const rewrite = cfg.coreRules === "rewrite-v1";
  if (rewrite) { // the shared config behind the row writers insists on these; the manifest already says both
    process.env.NETWORK ??= cfg.cluster === "devnet" ? "devnet" : "mainnet";
    process.env.PROGRAM_ID ??= programIds.core;
  }
  const data = rewrite ? new MarketData(store.db, oracle, manifestMarkets, Date.now, matcherCtxs) : null;
  const wsUrl = rewrite ? websocketUrl(live[0], process.env.LEAN_WS_URL) : null;
  if (wsUrl) addScrubs(wsUrl);
  const indexer = new Indexer({ store, rpc: resilientRpc(live), programs, sources, pollMs, env: process.env, log,
    ...(data ? { market: { data, dex, launcher: programIds.launcher, ...(wsUrl ? { socket: () => new WebSocket(wsUrl) as unknown as SocketLike } : {}),
      // LEAN_WS_STREAM=accounts: the old way, one accountSubscribe per market, oracle config and price source
      ...(wsUrl && process.env.LEAN_WS_STREAM !== "accounts" ? { stream: { program: programIds.core, filters: [{ dataSize: RW_MARKET_SIZE }, { memcmp: { offset: RwMktOff.dex, bytes: dex } }] } } : {}) } } : {}) });
  const loop = async () => {
    for (;;) {
      if (data) { await indexer.tick(); await sleep(250); }
      else { await indexer.pass(); await sleep(indexer.behind ? 1000 : pollMs); }
    }
  };
  // the write-behind buffer is written every quarter second on its own timer: a long pass (catch-up, slow RPC) must not hold the samples in memory; a failed write keeps its queue and is retried
  if (data) setInterval(() => { try { data.flush(); } catch (e) { log(`flush failed: ${red(String((e as Error).message ?? e)).slice(0, 120)}`); } }, 250).unref();
  const startedAt = Date.now(), progress = new Progress(startedAt);
  const snap = () => { const c = store.counts(); return [indexer.passes, indexer.lastSlot, indexer.scanned, c.transactions, c.events, c.trades, c.markets]; };
  setInterval(() => { try { progress.observe(snap(), Date.now()); } catch { /* a busy database: next tick */ } }, 10_000).unref();
  const staleMs = Number(process.env.LEAN_HEALTH_STALE_MS ?? 300_000) || 300_000;
  const api = createApi({ store, data, indexer, coreRules: cfg.coreRules, corsOrigins: cfg.corsOrigins, health: { startedAt, progress, snap, staleMs } });
  api.warm();
  api.hub.start();
  http.createServer(api).listen(port, host, () => log(`lean indexer on http://${host}:${port}  coreRules ${cfg.coreRules}  sources ${sources.map((s) => s.slice(0, 6)).join(",")}  endpoints ${urls.length}`));
  for (const sig of ["SIGTERM", "SIGINT"] as const) process.on(sig, () => { try { data?.flush(); } catch { /* the loss is the last quarter second of samples */ } process.exit(0); });
  void loop();
}
main().catch((e) => { console.error(`FATAL ${red(String(e?.message ?? e)).slice(0, 2000)}`); process.exit(1); });
