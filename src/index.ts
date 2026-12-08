import { getProgramIds } from "./lib/programIds.js";
import "dotenv/config";
import { readFileSync } from "node:fs";
import { Hono } from "hono";
import { serve } from "@hono/node-server";
import { getConnInfo } from "@hono/node-server/conninfo";
import { config, createLogger, initSentry, captureException, getSupabase, getConnection, sendCriticalAlert, sendInfoAlert, createAtlasWs, type AtlasWs } from "@percolatorct/shared";
import { MarketDiscovery } from "./services/MarketDiscovery.js";
import { startDiscovery } from "./services/discoveryWiring.js";
import { StatsCollector } from "./services/StatsCollector.js";
import { TradeIndexerPolling } from "./services/TradeIndexer.js";
import { HeliusWebhookManager } from "./services/HeliusWebhookManager.js";
import { EventStreamService } from "./services/EventStreamService.js";
import { webhookRoutes } from "./routes/webhook.js";
import { createHealthChecker } from "./lib/healthCache.js";
import { indexLag, createChainSlotCache } from "./lib/indexLag.js";
import { createDbMonitor } from "./lib/dbMonitor.js";
import { installUnhandledRejectionPolicy } from "./lib/unhandledRejection.js";
import { assertSkippedSignatureSinkReady } from "./lib/skippedSignatures.js";
import { getTradecpiCounters } from "./parsers/matcherFill.js";
import { LpVaultIndexer } from "./services/LpVaultIndexer.js";
import { RpcLpVaultChain } from "./lpVault/chain.js";
import { SupabaseLpVaultStore } from "./lpVault/store.js";
import { CURRENT_NETWORK } from "./network.js";
import { clientIp, trustedProxyDepth } from "./lib/clientIp.js";
import { createWebhookRateLimiter, webhookRateLimitPerMin, WEBHOOK_RATE_LIMIT_WINDOW_MS } from "./lib/webhookRateLimiter.js";
import { installSentryScrubber } from "./lib/sentryScrub.js";
import { loopLiveness, DEFAULT_WS_SILENCE_MS } from "./lib/loopLiveness.js";
import { deadlineConnection } from "./lib/rpcDeadline.js";
import { envInt } from "./lib/envNumbers.js";

// Initialize Sentry first
initSentry("indexer");
// Strip ?api-key= and the Discord webhook token from breadcrumbs/events before anything is sent.
if (process.env.SENTRY_DSN && !installSentryScrubber()) {
  // Only if shared ever resolves a different @sentry/node than ours: events would go out unscrubbed.
  console.warn("[Sentry] scrubber not installed: no client on this @sentry/node instance");
}
// X-1: if the optional skipped-signature JSONL sink is configured it must be writable; fail loudly at boot, not at the first skip.
assertSkippedSignatureSinkReady();

const logger = createLogger("indexer");
// Explicit policy (lib/unhandledRejection.ts): a stray rejected promise is logged and the
// process stays up, with or without SENTRY_DSN. Before, Node exited 1 unless Sentry's listener was installed.
installUnhandledRejectionPolicy(process, logger);
const HEALTH_CHECK_TIMEOUT_MS = 5_000;
/** #163: health probe cache window. Short so a real outage still surfaces fast. */
const HEALTH_CACHE_TTL_MS = Number(process.env.HEALTH_CACHE_TTL_MS ?? 5000);
// Restored: the HTTPS-enforcement guards in start() (WEBHOOK_URL / RPC_URL) reference this.
// It was dropped during the H-1 fix while two usages remained — a runtime ReferenceError
// on any non-HTTPS URL. The webhook auth fix itself now keys off NETWORK (see webhook.ts),
// so this constant only gates the production HTTPS-URL checks.
const IS_PRODUCTION = process.env.NODE_ENV === "production";

// Parsed once at boot; an invalid value is logged and falls back to 1.
const PROXY_DEPTH = trustedProxyDepth(process.env.TRUSTED_PROXY_DEPTH, (msg) => logger.error(msg));

// M-5: IP-based rate limiter for the webhook endpoint (lib/webhookRateLimiter.ts).
// #149 / S3-C11: key on the client IP behind TRUSTED_PROXY_DEPTH proxies (rightmost
// X-Forwarded-For hops), never the caller-written leftmost entry. See lib/clientIp.ts.
// GH#234: the budget defaults to 900/min (WEBHOOK_RATE_LIMIT_PER_MIN), above the measured
// live Helius delivery rate. The primary auth guard (HMAC secret) is the load-bearing
// protection; this limiter is a secondary DoS mitigation.
const webhookRateLimiter = createWebhookRateLimiter({
  maxRequests: webhookRateLimitPerMin(process.env.WEBHOOK_RATE_LIMIT_PER_MIN),
  windowMs: WEBHOOK_RATE_LIMIT_WINDOW_MS,
  keyOf: (c) => {
    let remoteAddress: string | undefined;
    try {
      remoteAddress = getConnInfo(c).remote.address;
    } catch {
      remoteAddress = undefined;
    }
    return clientIp({ header: (n) => c.req.header(n), remoteAddress, depth: PROXY_DEPTH });
  },
  onLimit: ({ ip, count }) => logger.warn("Rate limit exceeded", { ip, count }),
});
const rateLimiter = webhookRateLimiter.middleware;

// Prune expired buckets every 5 minutes to bound memory.
setInterval(() => webhookRateLimiter.pruneExpired(), 5 * 60_000);

function withTimeout<T>(promise: Promise<T>, ms: number, label: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${label} timed out after ${ms}ms`)), ms);
    promise.then(
      (val) => { clearTimeout(timer); resolve(val); },
      (err) => { clearTimeout(timer); reject(err); },
    );
  });
}

// Log build info via structured logger (previously used console.log which bypassed Sentry/log pipeline)
try {
  const pkg = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
  logger.info("Indexer service starting", {
    sdk: pkg.dependencies?.["@percolatorct/sdk"] ?? "unknown",
  });
} catch {
  logger.info("Indexer service starting");
}

const discovery = new MarketDiscovery();
const statsCollector = new StatsCollector(discovery);
const tradeIndexer = new TradeIndexerPolling();
const webhookManager = new HeliusWebhookManager();
// GH#207: Earn LP-vault cost basis. Polls each vault's registry PDA; see the service doc.
// Constructed in start() so a missing Supabase/RPC env fails there, not at import.
let lpVaultIndexer: LpVaultIndexer | null = null;

let atlasWs: AtlasWs | null = null;
let eventStream: EventStreamService | null = null;

/** HTTP server handle — assigned in start(), closed in shutdown(). */
let httpServer: ReturnType<typeof serve> | undefined;
let isShuttingDown = false;

const app = new Hono();

// SEC: Security headers middleware — applied to all responses.
// Hardens the HTTP surface against common attack vectors.
app.use("*", async (c, next) => {
  await next();

  // Prevent MIME-type sniffing (reduces XSS risk from misinterpreted content).
  c.header("X-Content-Type-Options", "nosniff");

  // Prevent clickjacking — this is an API, never meant to be framed.
  c.header("X-Frame-Options", "DENY");

  // Disable browser-side caching of responses (trade data, health status).
  c.header("Cache-Control", "no-store");

  // Remove the default Server header to reduce fingerprinting surface.
  c.header("Server", "");

  // M-6: Strict-Transport-Security (force HTTPS)
  c.header("Strict-Transport-Security", "max-age=31536000; includeSubDomains");

  // M-6: Content-Security-Policy (disable all resources for API safety)
  c.header("Content-Security-Policy", "default-src 'none'");
});

// SEC: Reject non-POST methods on webhook path early (defense in depth).
app.all("/webhook/trades", async (c, next) => {
  if (c.req.method !== "POST") {
    return c.json({ error: "Method not allowed" }, 405);
  }
  return next();
});

/**
 * Hung-RPC liveness: the HTTP server now listens BEFORE the first discovery (which used to hold the port closed for
 * as long as a hung RPC held discovery). Until start() has done everything it did before `serve()`, /health answers
 * 503 "starting" (503 "down" if start() threw) and webhook deliveries get 503 + Retry-After, which Helius retries,
 * exactly as it retried the refused connection before.
 */
let startupState: "starting" | "ready" | "failed" = "starting";
app.use("/webhook/trades", async (c, next) => {
  if (startupState !== "ready") {
    c.header("Retry-After", "30");
    return c.json({ error: "Indexer starting" }, 503);
  }
  return next();
});

// Mount the rate limiter on /webhook/trades
app.use("/webhook/trades", rateLimiter);

// Health endpoint with connectivity checks
// HTTP write path for trades: only POST /webhook/trades (mounted below), after signature verification
// in routes/webhook.ts. Backup indexing uses TradeIndexerPolling (RPC), not this server.
// #163: /health is unauthenticated and NOT covered by the rate limiter (which is
// scoped to /webhook/trades), yet every request used to issue a live getSlot()
// and a Supabase query. Sustained traffic burned the indexer's metered RPC
// credits and DB quota — the same budget discovery/stats/trade polling use, so
// flooding it could stall indexing. Probes are now cached for a short window
// AND coalesced, so a burst collapses to one backend round-trip.
const healthCheck = createHealthChecker({
  probeRpc: async () => {
    try {
      await withTimeout(getConnection().getSlot(), HEALTH_CHECK_TIMEOUT_MS, "RPC health check");
      return true;
    } catch (err) {
      logger.warn("RPC health check failed", { error: err instanceof Error ? err.message : err });
      return false;
    }
  },
  probeDb: async () => {
    try {
      await withTimeout(
        Promise.resolve(getSupabase().from("markets").select("id", { count: "exact", head: true })),
        HEALTH_CHECK_TIMEOUT_MS,
        "DB health check",
      );
      return true;
    } catch (err) {
      logger.warn("DB health check failed", { error: err instanceof Error ? err.message : err });
      return false;
    }
  },
  // Hung-RPC liveness: each polling loop reports progress (lib/loopLiveness.ts); one past its budget -> degraded.
  probeLoops: () => {
    const snap = loopLiveness.snapshot();
    const stale = Object.entries(snap).filter(([, s]) => !s.ok);
    if (stale.length > 0) {
      logger.warn("Loop liveness: loop(s) made no progress within their budget", {
        loops: Object.fromEntries(stale.map(([name, s]) => [name, { ageMs: s.ageMs, staleAfterMs: s.staleAfterMs }])),
      });
    }
    return Object.fromEntries(Object.entries(snap).map(([name, s]) => [name, s.ok]));
  },
  ttlMs: HEALTH_CACHE_TTL_MS,
});

// Public lag metric: slots, counts and milliseconds only. The chain slot is single-flight and TTL-cached (one RPC call per window,
// however many GETs), so this route cannot burn RPC credits the way an uncached probe would (#163).
const chainSlotOnce = createChainSlotCache({
  getSlot: () => withTimeout(getConnection().getSlot(), HEALTH_CHECK_TIMEOUT_MS, "lag chain slot"),
  ttlMs: HEALTH_CACHE_TTL_MS,
});
app.get("/health/lag", async (c) => {
  if (startupState !== "ready") return c.json({ status: "starting" }, 503);
  c.header("Cache-Control", "public, max-age=0, s-maxage=5");
  return c.json(indexLag.snapshot(await chainSlotOnce()));
});

app.get("/health", async (c) => {
  if (startupState !== "ready") {
    return c.json({ status: startupState === "failed" ? "down" : "starting", tradecpi: getTradecpiCounters() }, 503);
  }
  const { status } = await healthCheck();

  // Return 503 for both "down" and "degraded" so Docker healthcheck and
  // load balancers detect partial failures (e.g., DB down but RPC up).
  // Previously degraded returned 200, masking single-component outages.
  const statusCode = status === "ok" ? 200 : 503;
  
  // I-3: Mask checks and service name from unauthenticated callers
  // Counters only (no checks / no service detail): how TradeCpi fills were resolved since boot.
  return c.json({ status, tradecpi: getTradecpiCounters() }, statusCode);
});

app.route("/", webhookRoutes(discovery));

// SEC: Validate and sanitize port number at startup to prevent binding to
// unexpected ports or crashing on NaN.
const rawPort = Number(process.env.INDEXER_PORT ?? 3002);
const port = Number.isInteger(rawPort) && rawPort >= 1 && rawPort <= 65535 ? rawPort : 3002;
if (port !== rawPort) {
  logger.warn("Invalid INDEXER_PORT, falling back to default", { raw: process.env.INDEXER_PORT, fallback: port });
}

// DB connection monitoring (D-1: lib/dbMonitor.ts). supabase-js reports a lost DB as a
// resolved `{ error }`, not a throw, so the monitor checks `error` and times the probe out.
const dbMonitor = createDbMonitor({
  probe: () => getSupabase().from("markets").select("id", { count: "exact", head: true }),
  timeoutMs: HEALTH_CHECK_TIMEOUT_MS,
  sendLostAlert: (message) =>
    sendCriticalAlert("Indexer database connection lost", [{ name: "Error", value: message, inline: false }]),
  sendRestoredAlert: () => sendInfoAlert("Indexer database connection restored"),
  logError: (msg, meta) => logger.error(msg, meta),
});
const dbMonitorInterval = setInterval(() => void dbMonitor.tick(), 30_000); // Check every 30s

async function start() {
  // Validate NODE_ENV at startup
  const validNodeEnvs = ["production", "development", "test"];
  if (process.env.NODE_ENV && !validNodeEnvs.includes(process.env.NODE_ENV)) {
    logger.error("Invalid NODE_ENV configuration", {
      nodeEnv: process.env.NODE_ENV,
      validOptions: validNodeEnvs.join(", ")
    });
    throw new Error(`Invalid NODE_ENV: ${process.env.NODE_ENV}. Must be one of: ${validNodeEnvs.join(", ")}`);
  }

  // SEC: Validate WEBHOOK_URL to prevent webhook hijacking via misconfigured env var.
  // In production, reject non-HTTPS URLs — an attacker on the network path could
  // intercept webhook payloads containing trade data and authentication headers.
  if (config.webhookUrl) {
    try {
      const parsed = new URL(config.webhookUrl);
      if (parsed.protocol !== "https:") {
        if (IS_PRODUCTION) {
          throw new Error("WEBHOOK_URL must use HTTPS in production — HTTP exposes webhook auth headers to network eavesdropping");
        }
        logger.warn("WEBHOOK_URL uses non-HTTPS protocol — trades will be sent over insecure connection", {
          protocol: parsed.protocol,
        });
      }
    } catch (urlErr) {
      if (urlErr instanceof Error && urlErr.message.includes("must use HTTPS")) throw urlErr;
      logger.error("WEBHOOK_URL is not a valid URL — webhook registration will fail", {
        webhookUrl: config.webhookUrl?.slice(0, 50),
      });
    }
  }

  // SEC: Validate RPC_URL to ensure it's a valid HTTPS endpoint.
  // In production, reject non-HTTPS URLs — MITM on the RPC connection could
  // manipulate account state, prices, and trade data returned to the indexer.
  if (config.rpcUrl) {
    try {
      const parsed = new URL(config.rpcUrl);
      if (parsed.protocol !== "https:") {
        if (IS_PRODUCTION) {
          throw new Error("RPC_URL must use HTTPS in production — HTTP exposes RPC traffic to interception and manipulation");
        }
        logger.warn("RPC_URL uses non-HTTPS protocol — RPC calls will be unencrypted");
      }
    } catch (urlErr) {
      if (urlErr instanceof Error && urlErr.message.includes("must use HTTPS")) throw urlErr;
      logger.error("RPC_URL is not a valid URL — RPC calls will fail");
    }
  }

  // Listen now, not after discovery: /health answers ("starting") even when a hung RPC holds the first discovery.
  httpServer = serve({ fetch: app.fetch, port }, (info) => {
    logger.info("Indexer HTTP server listening (health reports starting until startup completes)", { port: info.port });
  });

  // PERC-8235: Verify Supabase connectivity at startup â surface DB issues early
  // instead of letting every sync operation fail silently with "Market sync failed".
  try {
    const { data, error } = await getSupabase().from("markets").select("slab_address").limit(1);
    if (error) {
      logger.error("Supabase connection test FAILED â DB operations will fail", {
        error: error.message,
        code: error.code,
        hint: error.hint,
        details: error.details,
      });
    } else {
      logger.info("Supabase connection test passed", { rowCount: data?.length ?? 0 });
    }
  } catch (dbErr) {
    logger.error("Supabase connection test threw â check DATABASE_URL / SUPABASE_URL", {
      error: dbErr instanceof Error ? dbErr.message : String(dbErr),
    });
  }

  // #223: register a just-discovered market immediately; full discovery every 5 min
  // (DISCOVERY_INTERVAL_MS) plus a one-call light pass every minute (DISCOVERY_LIGHT_INTERVAL_MS).
  await startDiscovery(discovery, statsCollector, process.env);
  statsCollector.start();
  const rpcPollingEnabled = process.env.INDEXER_RPC_POLLING_ENABLED !== "false";
  if (rpcPollingEnabled) {
    tradeIndexer.start();
  } else {
    logger.info("RPC fallback pollers disabled", {
      reason: "INDEXER_RPC_POLLING_ENABLED=false",
    });
  }
  if (process.env.LP_VAULT_INDEXER_ENABLED !== "false") {
    lpVaultIndexer = new LpVaultIndexer({
      chain: new RpcLpVaultChain(deadlineConnection(getConnection())),
      store: new SupabaseLpVaultStore(getSupabase()),
      network: CURRENT_NETWORK,
      programIds: getProgramIds(),
      pollIntervalMs: Number(process.env.LP_VAULT_POLL_INTERVAL_MS ?? 30_000),
    });
    lpVaultIndexer.start();
  } else {
    logger.info("LP-vault indexer disabled", { reason: "LP_VAULT_INDEXER_ENABLED=false" });
  }
  await webhookManager.start();

  // Phase 2: Atlas WebSocket event stream (opt-in; real-time complement to webhooks + polling).
  if (process.env.HELIUS_ATLAS_WS_URL) {
    try {
      atlasWs = createAtlasWs();
      const knownSlabs = Array.from(discovery.getMarkets().keys());
      eventStream = new EventStreamService({
        ws: atlasWs,
        programId: config.programId,
        connection: deadlineConnection(getConnection()),
        autoIndex: true,
        knownSlabs,
        // Hung-socket liveness: a stream silent for ATLAS_WS_SILENCE_MS (default 5 min; 0 = off) or closed is replaced
        // by a fresh socket and re-subscribed.
        silenceMs: process.env.ATLAS_WS_SILENCE_MS?.trim() === "0" ? 0 : envInt(process.env.ATLAS_WS_SILENCE_MS, {
          name: "ATLAS_WS_SILENCE_MS", fallback: DEFAULT_WS_SILENCE_MS, min: 1_000, max: 2 ** 31 - 1,
          warn: (m, c) => logger.warn(m, c),
        }),
        reconnect: () => {
          atlasWs = createAtlasWs();
          return atlasWs;
        },
      });
      await eventStream.start();
      logger.info("Atlas WS event-stream started", { slabCount: knownSlabs.length });

      // Pick up new slabs as discovery finds them (MarketDiscovery polls on interval).
      setInterval(() => {
        if (!eventStream) return;
        for (const slab of discovery.getMarkets().keys()) {
          eventStream.addKnownSlab(slab);
        }
      }, 60_000);
    } catch (err) {
      logger.error("Atlas WS failed to start — continuing with webhook + polling only", {
        error: err instanceof Error ? err.message : String(err),
      });
      captureException(err, { tags: { context: "atlas-ws-start" } });
    }
  } else {
    logger.info("Atlas WS event-stream disabled (HELIUS_ATLAS_WS_URL not set)");
  }
  
  startupState = "ready";
  logger.info("Indexer service started", { port });

  // Send startup alert
  await sendInfoAlert("Indexer service started", [
    { name: "Port", value: port.toString(), inline: true },
  ]);
}

start().catch((err) => {
  // Only a start() that never got ready is "down"; a failure after it (e.g. the startup alert) changes nothing.
  if (startupState !== "ready") startupState = "failed";
  logger.error("Failed to start indexer â staying alive for healthcheck + retry", {
    error: err instanceof Error ? err.message : String(err),
  });
  captureException(err, { tags: { context: "indexer-startup" } });
  // Don't exit â keep process alive so Railway healthcheck passes
  // Discovery will retry on its interval and pick up markets when they exist
});

/** Grace period for in-flight DB operations to complete after stopping services. */
const SHUTDOWN_DRAIN_MS = 3_000;

async function shutdown(signal: string): Promise<void> {
  if (isShuttingDown) {
    logger.warn("Shutdown already in progress, ignoring duplicate signal", { signal });
    return;
  }
  isShuttingDown = true;

  logger.info("Shutdown initiated", { signal });

  try {
    // Send shutdown alert
    await sendInfoAlert("Indexer service shutting down", [
      { name: "Signal", value: signal, inline: true },
    ]);

    // Close HTTP server first — stop accepting new webhook/health requests
    // while in-flight requests finish normally.
    if (httpServer) {
      httpServer.close();
      logger.info("HTTP server closed");
    }

    // Stop all services (clears timers and intervals — no new work starts)
    logger.info("Stopping market discovery");
    discovery.stop();

    logger.info("Stopping stats collector");
    statsCollector.stop();

    logger.info("Stopping trade indexer");
    tradeIndexer.stop();
    lpVaultIndexer?.stop();
    eventStream?.stop();

    logger.info("Stopping webhook manager");
    webhookManager.stop();

    logger.info("Stopping DB connection monitor");
    clearInterval(dbMonitorInterval);

    // Drain: give in-flight DB writes (webhook trade inserts, stats upserts)
    // time to complete before exiting. Without this, process.exit() kills
    // pending Supabase HTTP requests mid-flight.
    logger.info("Draining in-flight operations", { drainMs: SHUTDOWN_DRAIN_MS });
    await new Promise((r) => setTimeout(r, SHUTDOWN_DRAIN_MS));

    logger.info("Shutdown complete");
    process.exit(0);
  } catch (err) {
    logger.error("Error during shutdown", { error: err });
    captureException(err, { tags: { context: "indexer-shutdown" } });
    process.exit(1);
  }
}

process.once("SIGTERM", () => shutdown("SIGTERM"));
process.once("SIGINT", () => shutdown("SIGINT"));
// Trigger rebuild 20260401053418
