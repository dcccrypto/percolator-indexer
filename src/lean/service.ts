/**
 * Self-hosted Lean indexer for a Lean stack (devnet or mainnet-beta, chosen by the stack manifest + LEAN_CLUSTER, see config.ts): polls the stack's Dex account + Launcher + RiskController programs, decodes with decode.ts, stores in SQLite
 * (local-store.ts) and serves the history over HTTP. Read-only on chain.
 *
 *   tsx src/lean/service.ts --stack <public stack manifest json> --db <file.sqlite> [--port 8791] [--poll-ms 30000]
 *   env: LEAN_CLUSTER (devnet | mainnet-beta; required for mainnet-beta, must match the manifest), LEAN_RPC_URL (devnet default https://api.devnet.solana.com; REQUIRED on mainnet-beta),
 *        LEAN_RPC_FALLBACKS (comma list, `off` = none), LEAN_RPC_FALLBACK_FILE (file with one more url, never logged), LEAN_INDEXER_CORS_ORIGINS (devnet default *, mainnet-beta default none)
 *
 * HTTP (JSON; it serves public chain data; bind 127.0.0.1 unless you mean otherwise, LEAN_INDEXER_HOST):
 *   GET /health                       { ok, status (ok | catching-up | degraded | stale), behind, lastPassAgeSec, passes, lastError, newestSlot, counts, skippedSignatures, backfilled }   503 when the poll loop has not completed a pass for 5 min; status degraded while a transaction was given up on
 *   GET /lean/trades?trader=&market=&limit=      newest first
 *   GET /lean/markets?limit=
 *   GET /lean/events?actor=&market=&kind=&limit=
 */
import fs from "node:fs";
import http from "node:http";
import { ingestLean, programsFromJson } from "./ingest.js";
import { addScrubs, red, resilientRpc } from "./rpc-util.js";
import { LocalLeanStore } from "./local-store.js";
import { ownerUnknownGate } from "./unknownGate.js";
import { bindStoreCluster, bindStoreDex, corsHeader, programsOf, resolveLeanConfig } from "./config.js";

const arg = (n: string, d?: string) => { const i = process.argv.indexOf(n); return i > 0 && process.argv[i + 1] ? process.argv[i + 1] : d; };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const log = (l: string) => console.log(`${new Date().toISOString()} ${red(l)}`);

async function main() {
  const stack = JSON.parse(fs.readFileSync(arg("--stack")!, "utf8"));
  const cfg = resolveLeanConfig(stack, process.env, (f) => (fs.existsSync(f) ? fs.readFileSync(f, "utf8") : null)); // before the database file is opened and before any RPC call
  const { programs: programIds, sources, dex } = programsOf(stack);
  const programs = programsFromJson({ ...programIds, dex }); // dex: Core instructions of another Dex that merely name this one are not recorded (audit I-1)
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
  const rpc = resilientRpc(live);
  const deps = store.deps();
  let rereadPending = store.startReread(); // the transactions decoded before the wind-down close existed are decoded again by the next full pass
  let lastPass = 0, lastSlot = 0, passes = 0, lastErr = "", behind = store.getMeta("catchup") !== null; // persisted: a restart in the middle of a catch-up must resume it
  const unknownGate = ownerUnknownGate(Number(process.env.LEAN_OWNER_UNKNOWN_RETRIES ?? 3)); // a tx with an owner-unknown drop is read again by the next passes (the owning creation row may be recorded by then), a few times
  const failures = new Map<string, { n: number; since: number }>(); // signature -> consecutive passes that could not fetch it, and since when
  const GIVE_UP_MS = Number(process.env.LEAN_GIVE_UP_MS ?? 600_000); // gives up only after BOTH N passes AND this much wall-clock time (a catch-up pass repeats every second)
  const MAX_FETCH_FAILS = Number(process.env.LEAN_MAX_FETCH_FAILS ?? 20);
  const loop = async () => {
    for (;;) {
      try {
        const first = store.getMeta("backfilled") === null, full = first || behind; // behind: the last pass was cut short, so older unseen signatures may sit under seen ones
        // oldest first; the pass STOPS at the first transaction it cannot fetch (nothing newer is recorded ahead of it) and retries it next pass
        const r = await ingestLean({ rpc, programs, sourceAddresses: sources, limit: full ? 1000 : 100, maxPages: full ? Number(process.env.LEAN_BACKFILL_PAGES ?? 300) : 40, pageToEnd: full, abortIfTruncated: !full, deps, headState: true, stopOnFetchError: true, fetchAhead: Number(process.env.LEAN_FETCH_AHEAD ?? 8),
          skip: (s) => store.seen(s), onFailedOnChain: (sig, slot) => store.markSeen(sig, slot), onDecoded: (d, info) => { if (unknownGate.keepOpen(info.signature, d.ownerUnknown.length)) return; store.markSeen(info.signature, info.slot); failures.delete(info.signature); lastSlot = Math.max(lastSlot, info.slot); } });
        // a cut-short steady pass recorded nothing (abortIfTruncated): the next pass is a full one. A full pass ends the catch-up only when it ran clean to the end of the listing.
        if (!full && r.truncated) { behind = true; store.setMeta("catchup", new Date().toISOString()); }
        if (full && r.truncated) log("ALARM a full pass is truncated (more than LEAN_BACKFILL_PAGES x 1000 signatures on a source): older history is not reached");
        else if (full && !r.fetchErrors.length && !r.truncated) {
          store.deleteMeta("catchup");
          const e = store.endCleanFullPass(first, rereadPending); // see there: the first pass of a fresh DB re-arms the re-read, only a later clean full pass finishes it
          rereadPending = e.reread; behind = e.behind;
        }
        lastPass = Date.now(); passes++; lastErr = "";
        if (r.fetchErrors.length) {
          const f = r.fetchErrors[0], prev = failures.get(f.signature), n = (prev?.n ?? 0) + 1, since = prev?.since ?? Date.now(); failures.set(f.signature, { n, since });
          lastErr = red(`cannot fetch ${f.signature.slice(0, 12)}… (${n}/${MAX_FETCH_FAILS}): ${f.error.slice(0, 120)}`);
          if (n >= MAX_FETCH_FAILS && Date.now() - since >= GIVE_UP_MS) { store.markSeen(f.signature, 0); store.setMeta(`skipped:${f.signature}`, f.error.slice(0, 200)); failures.delete(f.signature); log(`ALARM gave up on ${f.signature} after ${n} passes: ${f.error.slice(0, 120)}`); }
        }
        for (const u of r.ownerUnknown) store.setMeta(`ownerunknown:${u.signature}`, `${u.program} op ${u.op} account ${u.account ?? "-"}`); // audit / retry list: distinct from the foreign-Dex skips
        if (r.signatures.length) log(`pass ${passes}: ${r.signatures.length} new signature(s), trades ${r.trades} markets ${r.markets} events ${r.events} unresolved ${r.unresolved.length} fetchErrors ${r.fetchErrors.length}${r.provenForeignTxs ? ` foreignDexTxs ${r.provenForeignTxs} (skipped: another Dex)` : ""}${r.ownerUnknown.length ? ` OWNER-UNKNOWN ${r.ownerUnknown.length} instruction(s) in ${r.ownerUnknownTxs} tx (skipped, not proven foreign: ${r.ownerUnknown.slice(0, 5).map((u) => `${u.signature.slice(0, 12)}…/${u.program}${u.op}`).join(" ")})` : ""}${r.truncated ? " TRUNCATED (more history than one pass reads: catching up)" : ""}`);
      } catch (e) { lastErr = red(String((e as Error).message ?? e)).slice(0, 200); log(`pass failed: ${lastErr}`); }
      await sleep(behind ? 1000 : pollMs);
    }
  };
  const json = (res: http.ServerResponse, code: number, body: unknown) => { const acao = corsHeader(cfg.corsOrigins, res.req?.headers.origin); res.writeHead(code, { "content-type": "application/json", ...(acao ? { "access-control-allow-origin": acao, ...(acao === "*" ? {} : { vary: "Origin" }) } : {}), "cache-control": "no-store" }); res.end(JSON.stringify(body)); };
  http.createServer((req, res) => {
    try {
      const u = new URL(req.url ?? "/", "http://x"), q = u.searchParams, limit = Math.min(Math.max(Math.floor(Number(q.get("limit") ?? 100)) || 100, 1), 1000);
      if (u.pathname === "/health") { const age = lastPass ? Math.round((Date.now() - lastPass) / 1000) : null, ok = age !== null && age < 300; return json(res, ok ? 200 : 503, { ok, status: !ok ? "stale" : store.skipped() > 0 ? "degraded" : (behind || store.getMeta("backfilled") === null) ? "catching-up" : "ok", behind, lastPassAgeSec: age, passes, lastError: lastErr, newestSlot: lastSlot, counts: store.counts(), skippedSignatures: store.skipped(), backfilled: store.getMeta("backfilled") }); }
      if (u.pathname === "/lean/trades") return json(res, 200, { trades: store.trades({ trader: q.get("trader") ?? undefined, market: q.get("market") ?? undefined, limit }) });
      if (u.pathname === "/lean/markets") return json(res, 200, { markets: store.markets(limit) });
      if (u.pathname === "/lean/events") return json(res, 200, { events: store.events({ actor: q.get("actor") ?? undefined, market: q.get("market") ?? undefined, kind: q.get("kind") ?? undefined, limit }) });
      json(res, 404, { error: "not found" });
    } catch (e) { json(res, 500, { error: red(String((e as Error).message ?? e)).slice(0, 200) }); }
  }).listen(port, host, () => log(`lean indexer on http://${host}:${port}  sources ${sources.map((s) => s.slice(0, 6)).join(",")}  endpoints ${urls.length}`));
  void loop();
}
main().catch((e) => { console.error(`FATAL ${red(String(e?.message ?? e)).slice(0, 300)}`); process.exit(1); });
