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
import { healthOf, readyOf, type HealthIn, type Progress } from "./health.js";
import { fillsOf, positionsOf } from "./positions.js";
import type { Status } from "./proof.js";

/** what the API needs to know about the indexing loop */
export interface IndexerView {
  lastPass: number; lastSlot: number; passes: number; lastErr: string; behind: boolean;
  socket: { healthy(): boolean } | null;
  complete(): boolean;
  /** what the loop vouches for: the slot up to which everything is read, and whether anything known is missing (proof.ts) */
  status(): Status;
  /** a pass younger than this is not stale (the health check) */
  staleMs: number;
  requestsLastMinute(): number;
  scanned?: number;
  failing?: boolean;
}

export interface ApiOptions { store: LocalLeanStore; data: MarketData | null; indexer: IndexerView; coreRules: CoreRules; corsOrigins: string[] | null; now?: () => number; maxBytes?: number;
  /** /health and /ready: when the process started, its progress clock and the figures it moves with (service.ts) */
  health?: { startedAt: number; progress: Progress; snap: () => unknown[]; staleMs?: number } }

/** a rebuilt answer is reused at least this long after a write, and at most this long without one */
export const FLOOR_MS = 250, MAX_AGE_MS = 5000, STATS_MS = 500, SLOW_STATS_MS = 5000, STATS_STALE_MS = 15_000, HEALTH_MS = 500, MAX_ENTRIES = 2000, MAX_BYTES = 48_000_000, MAX_BODY = 4_000_000;

const ADDRESS = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;

interface Entry { at: number; version: number; code: number; body: string; cache: string; sid?: string }

export function createApi(o: ApiOptions): http.RequestListener & { cacheSize(): number; cacheBytes(): number; hub: StreamHub; warm(): void } {
  const { store, data, indexer, coreRules, corsOrigins } = o, now = o.now ?? Date.now, maxBytes = o.maxBytes ?? MAX_BYTES;
  const cache = new Map<string, Entry>();
  const hub = new StreamHub(store, data, now, (origin) => corsHeader(corsOrigins, origin), () => ({ slot: indexer.lastSlot || null, passAgeMs: indexer.lastPass ? Math.max(0, now() - indexer.lastPass) : null, ws: indexer.socket ? (indexer.socket.healthy() ? "up" as const : "down" as const) : "off" as const }));
  let bytes = 0;
  const drop = (k: string) => { const e = cache.get(k); if (e) { bytes -= e.body.length; cache.delete(k); } };
  /** bounded by entries and by bytes (the oldest go first; a body over MAX_BODY is answered but not kept): one reader asking for many different limits cannot fill the memory */
  const remember = (k: string, e: Entry) => {
    drop(k);
    if (e.body.length > MAX_BODY) return e;
    const t = now();
    if (cache.size >= MAX_ENTRIES || bytes + e.body.length > maxBytes) {
      for (const [old, x] of cache) if (t - x.at >= MAX_AGE_MS) drop(old); // expired first
      for (const old of cache.keys()) { if (cache.size < MAX_ENTRIES * 3 / 4 && bytes + e.body.length <= maxBytes * 3 / 4) break; drop(old); }
    }
    cache.set(k, e); bytes += e.body.length; return e;
  };
  const fresh = (e: Entry | undefined, t: number): e is Entry => !!e && t - e.at < MAX_AGE_MS && (e.version === store.version || t - e.at < FLOOR_MS);

  const send = (res: http.ServerResponse, e: Entry) => {
    const t = now(), acao = corsHeader(corsOrigins, res.req?.headers.origin);
    res.writeHead(e.code, {
      "content-type": "application/json",
      ...(acao ? { "access-control-expose-headers": "x-data-age-ms, x-indexer-pass-age-ms, x-stream-id", "access-control-allow-origin": acao, ...(acao === "*" ? {} : { vary: "Origin" }) } : {}),
      "cache-control": e.cache,
      ...(e.sid ? { "x-stream-id": e.sid } : {}), // a list built at this stream id, resumed from it by /lean/stream?lastEventId=, misses no row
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
    const sid = hub.id(); // taken before the rows are read: a row that lands in between is in the list and in the replay, never in neither
    const e = build(); e.sid = sid;
    return remember(key, e);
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

  let health: { at: number; ok: boolean; ready: boolean; reasons: string[]; body: Record<string, unknown> } | null = null;
  const healthState = () => {
    const t = now();
    if (health && t - health.at < HEALTH_MS) return health;
    const { lastPass, lastSlot, passes, lastErr, behind } = indexer, ho = o.health;
    const websocket = data ? (indexer.socket ? (indexer.socket.healthy() ? "up" : "down") : "off") as "up" | "down" | "off" : undefined;
    // the configured limit (LEAN_HEALTH_STALE_MS, default 5 min), plus what a safety pass slower than the default adds (a slower safety pass is not an outage)
    const i: HealthIn = { now: t, startedAt: ho?.startedAt ?? t, lastPass, progressAt: ho ? ho.progress.at : lastPass, passes, behind, backfilled: store.getMeta("backfilled"), skipped: store.skipped(), websocket, failing: !!indexer.failing, staleMs: (ho?.staleMs ?? 300_000) + Math.max(0, indexer.staleMs - 300_000) };
    if (ho) ho.progress.observe(ho.snap(), t);
    const h = healthOf(i), r = readyOf(i);
    health = { at: t, ok: h.ok, ready: r.ready, reasons: r.reasons, body: { ok: h.ok, coreRules, status: h.status, behind, lastPassAgeSec: h.lastPassAgeSec, lastProgressAgeSec: h.lastProgressAgeSec, passes, lastError: lastErr, newestSlot: lastSlot, counts: store.counts(), skippedSignatures: store.skipped(), backfilled: store.getMeta("backfilled"), ...(data ? { websocket, rpcRequestsLastMinute: indexer.requestsLastMinute() } : {}) } };
    return health;
  };

  const LIST = "public, max-age=1";
  const listener: http.RequestListener = (req, res) => {
    try {
      const u = new URL(req.url ?? "/", "http://x"), q = u.searchParams, limit = Math.min(Math.max(Math.floor(Number(q.get("limit") ?? 100)) || 100, 1), 1000);
      if (u.pathname === "/lean/stream") return hub.attach(req, res, q);
      if (u.pathname === "/health") { const h = healthState(); return send(res, { at: h.at, version: store.version, code: h.ok ? 200 : 503, body: JSON.stringify(h.body), cache: "no-store" }); }
      if (u.pathname === "/ready") { const h = healthState(); return send(res, { at: h.at, version: store.version, code: h.ready ? 200 : 503, body: JSON.stringify({ ready: h.ready, reasons: h.reasons, ...h.body }), cache: "no-store" }); }
      if (data && u.pathname === "/lean/market-stats") return send(res, stats());
      if (data && u.pathname === "/lean/candles") {
        const market = q.get("market") ?? "", secs = Number(q.get("secs") ?? 60), before = q.get("before") === null ? undefined : Number(q.get("before"));
        if (!market || !(CANDLE_SECS as readonly number[]).includes(secs) || (before !== undefined && !(before >= 0))) return send(res, entry(400, { error: `market, secs (${CANDLE_SECS.join("|")}) and an optional before (unix ms)` }));
        return send(res, cached(`c|${market}|${secs}|${before ?? ""}`, () => entry(200, { market, secs, candles: data.candles(market, secs, before, indexer.complete()) }, LIST)));
      }
      if (u.pathname === "/lean/trades") { const trader = q.get("trader") ?? undefined, market = q.get("market") ?? undefined; return send(res, cached(`t|${trader ?? ""}|${market ?? ""}|${limit}`, () => entry(200, store.tradesJson({ trader, market, limit }), LIST))); }
      if (data && coreRules === "rewrite-v1" && (u.pathname === "/lean/positions" || u.pathname === "/lean/fills")) { // the fold follows the rewritten Core only
        const trader = q.get("trader") ?? "", market = q.get("market") ?? undefined;
        if (!ADDRESS.test(trader)) return send(res, entry(400, { error: "trader (base58 address) is required" }));
        if (market !== undefined && !ADDRESS.test(market)) return send(res, entry(400, { error: "market must be a base58 address" }));
        if (u.pathname === "/lean/positions") return send(res, cached(`p|${trader}`, () => entry(200, positionsOf(store, data, trader, indexer.status()), LIST)));
        return send(res, cached(`f|${trader}|${market ?? ""}|${limit}`, () => entry(200, fillsOf(store, trader, market, limit, indexer.status(), data), LIST)));
      }
      if (u.pathname === "/lean/markets") { const since = q.get("since") === null ? -1 : Number(q.get("since")) || 0; return send(res, cached(`m|${since}|${limit}`, () => entry(200, store.marketsJson(limit, since), LIST))); }
      if (u.pathname === "/lean/events") { const actor = q.get("actor") ?? undefined, market = q.get("market") ?? undefined, kind = q.get("kind") ?? undefined; return send(res, cached(`e|${actor ?? ""}|${market ?? ""}|${kind ?? ""}|${limit}`, () => entry(200, store.eventsJson({ actor, market, kind, limit }), LIST))); }
      send(res, entry(404, { error: "not found" }));
    } catch (e) { send(res, entry(500, { error: red(String((e as Error).message ?? e)).slice(0, 200) })); }
  };
  return Object.assign(listener, { cacheSize: () => cache.size, cacheBytes: () => bytes, hub, warm });
}
