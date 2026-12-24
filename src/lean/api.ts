/**
 * The HTTP read side of the Lean indexer (service.ts mounts it). Moved out of service.ts so it can be tested and measured on its own.
 * Behaviour is the one service.ts had; see the routes listed in service.ts.
 */
import http from "node:http";
import { CANDLE_SECS, type MarketData } from "./marketData.js";
import type { LocalLeanStore } from "./local-store.js";
import { corsHeader, type CoreRules } from "./config.js";
import { red } from "./rpc-util.js";

/** what the API needs to know about the indexing loop */
export interface IndexerView {
  lastPass: number; lastSlot: number; passes: number; lastErr: string; behind: boolean;
  socket: { healthy(): boolean } | null;
  complete(): boolean;
  requestsLastMinute(): number;
}

export interface ApiOptions { store: LocalLeanStore; data: MarketData | null; indexer: IndexerView; coreRules: CoreRules; corsOrigins: string[] | null }

export function createApi(o: ApiOptions): http.RequestListener {
  const { store, data, indexer, coreRules, corsOrigins } = o;
  let stats: { at: number; body: unknown } | null = null;
  const json = (res: http.ServerResponse, code: number, body: unknown, cache = "no-store") => { const acao = corsHeader(corsOrigins, res.req?.headers.origin); res.writeHead(code, { "content-type": "application/json", ...(acao ? { "access-control-allow-origin": acao, ...(acao === "*" ? {} : { vary: "Origin" }) } : {}), "cache-control": cache }); res.end(JSON.stringify(body)); };
  return (req, res) => {
    try {
      const u = new URL(req.url ?? "/", "http://x"), q = u.searchParams, limit = Math.min(Math.max(Math.floor(Number(q.get("limit") ?? 100)) || 100, 1), 1000);
      if (u.pathname === "/health") { const { lastPass, lastSlot, passes, lastErr, behind } = indexer; const age = lastPass ? Math.round((Date.now() - lastPass) / 1000) : null, ok = age !== null && age < 300; return json(res, ok ? 200 : 503, { ok, coreRules, status: !ok ? "stale" : store.skipped() > 0 ? "degraded" : (behind || store.getMeta("backfilled") === null) ? "catching-up" : "ok", behind, lastPassAgeSec: age, passes, lastError: lastErr, newestSlot: lastSlot, counts: store.counts(), skippedSignatures: store.skipped(), backfilled: store.getMeta("backfilled"), ...(data ? { websocket: indexer.socket ? (indexer.socket.healthy() ? "up" : "down") : "off", rpcRequestsLastMinute: indexer.requestsLastMinute() } : {}) }); }
      if (data && u.pathname === "/lean/market-stats") {
        if (!stats || Date.now() - stats.at >= 5000) stats = { at: Date.now(), body: data.stats(indexer.complete()) };
        return json(res, 200, stats.body, "public, max-age=5");
      }
      if (data && u.pathname === "/lean/candles") {
        const market = q.get("market") ?? "", secs = Number(q.get("secs") ?? 60), before = q.get("before") === null ? undefined : Number(q.get("before"));
        if (!market || !(CANDLE_SECS as readonly number[]).includes(secs) || (before !== undefined && !(before >= 0))) return json(res, 400, { error: `market, secs (${CANDLE_SECS.join("|")}) and an optional before (unix ms)` });
        return json(res, 200, { market, secs, candles: data.candles(market, secs, before, indexer.complete()) }, "public, max-age=5");
      }
      if (u.pathname === "/lean/trades") return json(res, 200, { trades: store.trades({ trader: q.get("trader") ?? undefined, market: q.get("market") ?? undefined, limit }) });
      if (u.pathname === "/lean/markets") return json(res, 200, { markets: store.markets(limit, q.get("since") === null ? -1 : Number(q.get("since")) || 0) });
      if (u.pathname === "/lean/events") return json(res, 200, { events: store.events({ actor: q.get("actor") ?? undefined, market: q.get("market") ?? undefined, kind: q.get("kind") ?? undefined, limit }) });
      json(res, 404, { error: "not found" });
    } catch (e) { json(res, 500, { error: red(String((e as Error).message ?? e)).slice(0, 200) }); }
  };
}
