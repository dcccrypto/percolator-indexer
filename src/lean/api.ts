/**
 * The HTTP read side of the Lean indexer (service.ts mounts it).
 *
 * data-path-1224: every answer is built once and shared.
 *   - a response cache keyed by the request: valid while the store has not changed (`store.version`), and for at least 250 ms after it did, so a burst of writes
 *     costs at most four rebuilds a second per URL, however many readers ask; never older than MAX_AGE_MS
 *   - /lean/market-stats is served stale while it is rebuilt in the background (it is the one expensive answer): no request waits for it
 *   - every answer says how old its data is: `x-data-age-ms` (time since it was built) and `x-indexer-pass-age-ms` (time since the indexer last finished a pass);
 *     the lists carry `cache-control: public, max-age=1` so an edge cache (Cloudflare) shares one origin request per second per URL between all readers
 *   - bodies are JSON text assembled from stored row text, not parsed and written again (bodies are byte-for-byte what the old code sent, apart from key order of `kind`, see local-store.ts)
 * Routes and their meaning: see service.ts.
 */
import http from "node:http";
import { CANDLE_SECS, type MarketData } from "./marketData.js";
import type { LocalLeanStore } from "./local-store.js";
import { corsHeader, type CoreRules } from "./config.js";
import { red } from "./rpc-util.js";
import { StreamHub } from "./stream.js";

/** what the API needs to know about the indexing loop */
export interface IndexerView {
  lastPass: number; lastSlot: number; passes: number; lastErr: string; behind: boolean;
  socket: { healthy(): boolean } | null;
  complete(): boolean;
  requestsLastMinute(): number;
}

export interface ApiOptions { store: LocalLeanStore; data: MarketData | null; indexer: IndexerView; coreRules: CoreRules; corsOrigins: string[] | null; now?: () => number }

/** a rebuilt answer is reused at least this long after a write, and at most this long without one */
export const FLOOR_MS = 250, MAX_AGE_MS = 5000, STATS_MS = 500, SLOW_STATS_MS = 5000, STATS_STALE_MS = 15_000, HEALTH_MS = 500, MAX_ENTRIES = 2000;

interface Entry { at: number; version: number; code: number; body: string; cache: string }

export function createApi(o: ApiOptions): http.RequestListener & { cacheSize(): number; hub: StreamHub; warm(): void } {
  const { store, data, indexer, coreRules, corsOrigins } = o, now = o.now ?? Date.now;
  const cache = new Map<string, Entry>();
  const hub = new StreamHub(store, data, now, (origin) => corsHeader(corsOrigins, origin));
  const remember = (k: string, e: Entry) => { if (cache.size >= MAX_ENTRIES) { for (const old of [...cache.keys()].slice(0, MAX_ENTRIES / 4)) cache.delete(old); } cache.set(k, e); return e; };
  const fresh = (e: Entry | undefined, t: number): e is Entry => !!e && t - e.at < MAX_AGE_MS && (e.version === store.version || t - e.at < FLOOR_MS);

  const send = (res: http.ServerResponse, e: Entry) => {
    const t = now(), acao = corsHeader(corsOrigins, res.req?.headers.origin);
    res.writeHead(e.code, {
      "content-type": "application/json",
      ...(acao ? { "access-control-allow-origin": acao, ...(acao === "*" ? {} : { vary: "Origin" }) } : {}),
      "cache-control": e.cache,
      "x-data-age-ms": String(Math.max(0, t - e.at)),
      "x-indexer-pass-age-ms": indexer.lastPass ? String(Math.max(0, t - indexer.lastPass)) : "-1",
    });
    res.end(e.body);
  };
  const entry = (code: number, body: unknown, cacheControl = "no-store"): Entry => ({ at: now(), version: store.version, code, body: typeof body === "string" ? body : JSON.stringify(body), cache: cacheControl });

  /** a cached answer for `key`, built by `build` when there is none that is fresh */
  const cached = (key: string, build: () => Entry): Entry => {
    const t = now(), hit = cache.get(key);
    if (fresh(hit, t)) return hit;
    return remember(key, build());
  };

  let statsBuilding = false;
  const buildStats = () => entry(200, data!.stats(indexer.complete(), SLOW_STATS_MS), `public, max-age=1`);
  /** a first answer built before the first reader comes (the service calls it once at start): the first rebuild reads a day of candles */
  const warm = () => { if (data) remember("stats", buildStats()); };
  const stats = (): Entry => {
    const t = now(), hit = cache.get("stats");
    if (hit && t - hit.at < STATS_MS) return hit;
    if (hit && t - hit.at < STATS_STALE_MS) { // stale: answer now, rebuild after this request
      if (!statsBuilding) { statsBuilding = true; setImmediate(() => { try { remember("stats", buildStats()); } catch { /* the stale answer stays, and ages */ } finally { statsBuilding = false; } }); }
      return hit;
    }
    return remember("stats", buildStats());
  };

  let health: { at: number; body: string; code: number } | null = null;
  const healthBody = () => {
    const t = now();
    if (health && t - health.at < HEALTH_MS) return health;
    const { lastPass, lastSlot, passes, lastErr, behind } = indexer, age = lastPass ? Math.round((t - lastPass) / 1000) : null, ok = age !== null && age < 300;
    health = { at: t, code: ok ? 200 : 503, body: JSON.stringify({ ok, coreRules, status: !ok ? "stale" : store.skipped() > 0 ? "degraded" : (behind || store.getMeta("backfilled") === null) ? "catching-up" : "ok", behind, lastPassAgeSec: age, passes, lastError: lastErr, newestSlot: lastSlot, counts: store.counts(), skippedSignatures: store.skipped(), backfilled: store.getMeta("backfilled"), ...(data ? { websocket: indexer.socket ? (indexer.socket.healthy() ? "up" : "down") : "off", rpcRequestsLastMinute: indexer.requestsLastMinute() } : {}) }) };
    return health;
  };

  const LIST = "public, max-age=1";
  const listener: http.RequestListener = (req, res) => {
    try {
      const u = new URL(req.url ?? "/", "http://x"), q = u.searchParams, limit = Math.min(Math.max(Math.floor(Number(q.get("limit") ?? 100)) || 100, 1), 1000);
      if (u.pathname === "/lean/stream") return hub.attach(req, res, q);
      if (u.pathname === "/health") { const h = healthBody(); return send(res, { at: h.at, version: store.version, code: h.code, body: h.body, cache: "no-store" }); }
      if (data && u.pathname === "/lean/market-stats") return send(res, stats());
      if (data && u.pathname === "/lean/candles") {
        const market = q.get("market") ?? "", secs = Number(q.get("secs") ?? 60), before = q.get("before") === null ? undefined : Number(q.get("before"));
        if (!market || !(CANDLE_SECS as readonly number[]).includes(secs) || (before !== undefined && !(before >= 0))) return send(res, entry(400, { error: `market, secs (${CANDLE_SECS.join("|")}) and an optional before (unix ms)` }));
        return send(res, cached(`c|${market}|${secs}|${before ?? ""}`, () => entry(200, { market, secs, candles: data.candles(market, secs, before, indexer.complete()) }, LIST)));
      }
      if (u.pathname === "/lean/trades") { const trader = q.get("trader") ?? undefined, market = q.get("market") ?? undefined; return send(res, cached(`t|${trader ?? ""}|${market ?? ""}|${limit}`, () => entry(200, store.tradesJson({ trader, market, limit }), LIST))); }
      if (u.pathname === "/lean/markets") { const since = q.get("since") === null ? -1 : Number(q.get("since")) || 0; return send(res, cached(`m|${since}|${limit}`, () => entry(200, store.marketsJson(limit, since), LIST))); }
      if (u.pathname === "/lean/events") { const actor = q.get("actor") ?? undefined, market = q.get("market") ?? undefined, kind = q.get("kind") ?? undefined; return send(res, cached(`e|${actor ?? ""}|${market ?? ""}|${kind ?? ""}|${limit}`, () => entry(200, store.eventsJson({ actor, market, kind, limit }), LIST))); }
      send(res, entry(404, { error: "not found" }));
    } catch (e) { send(res, entry(500, { error: red(String((e as Error).message ?? e)).slice(0, 200) })); }
  };
  return Object.assign(listener, { cacheSize: () => cache.size, hub, warm });
}
