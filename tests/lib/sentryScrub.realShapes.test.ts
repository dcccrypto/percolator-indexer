// J-20261212-IDX-REPORT-SENTRYSCRUBREALERRORS: the real shapes of secret-bearing strings the indexer
// and its deps produce, placed in every field of a full Sentry event, sent through a real Sentry
// client (shared's initSentry + installSentryScrubber, as src/index.ts:35 does) to a stub ingest.
// Each cell records whether the secret reached the wire. FAKE values only, built at runtime with the
// real shape (UUID Helius key, HS256 service_role JWT, sb_secret_ key, Discord id/token, ...); a
// literal secret in this file would also show up through Sentry's source context.
//
// The matrix is pinned: a new leak fails, and so does a gap that closes (update KNOWN_GAPS then).
// Set SCRUB_REALSHAPES_TABLE=<path> to write the markdown table of every cell.
import { describe, it, expect, afterAll } from "vitest";
import http from "node:http";
import { randomBytes, randomUUID } from "node:crypto";
import { writeFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import type { AddressInfo } from "node:net";
// Static imports: loaded at collection, outside the test timeout (see sentryScrub.test.ts).
import * as Sentry from "@sentry/node";
import { initSentry, captureException } from "@percolatorct/shared/dist/sentry.js";
import { configuredSecrets, installSentryScrubber, scrubDeep } from "../../src/lib/sentryScrub.js";

// ---- fakes of the real shapes ---------------------------------------------------------------
const b64url = (b: Buffer | string) => Buffer.from(b).toString("base64url");
const lower = (n: number) => Array.from(randomBytes(n), (x) => String.fromCharCode(97 + (x % 26))).join("");
const digits = (n: number) => Array.from(randomBytes(n), (x, i) => String((x % 9) + (i === 0 ? 1 : 0))).join("");

const HELIUS_KEY = randomUUID(); // Helius keys are UUIDs
const SB_REF = lower(20);
const SUPA_JWT = [
  b64url(JSON.stringify({ alg: "HS256", typ: "JWT" })),
  b64url(JSON.stringify({ iss: "supabase", ref: SB_REF, role: "service_role", iat: 1730000000, exp: 2045576000 })),
  b64url(randomBytes(32)),
].join(".");
const SB_SECRET = ["sb", "secret", b64url(randomBytes(24))].join("_"); // new-format Supabase secret key
const WEBHOOK_SECRET = randomBytes(32).toString("base64"); // HELIUS_WEBHOOK_SECRET (Authorization header); base64 has + / =
const WEBHOOK_SECRET_SHORT = lower(6); // under configuredSecrets' 8-char floor
const DISCORD_ID = digits(19);
const DISCORD_TOKEN = b64url(randomBytes(51)); // 68 chars
const PG_PASSWORD = b64url(randomBytes(18));
const PATH_TOKEN = randomBytes(20).toString("hex"); // QuickNode/Triton-style RPC: token in the path
const WEBHOOK_ID = randomUUID();

const HELIUS_RPC = `https://devnet.helius-rpc.com/?api-key=${HELIUS_KEY}`;
const PATH_RPC = `https://example-x.solana-devnet.quiknode.pro/${PATH_TOKEN}/`;
const DISCORD_URL = `https://discord.com/api/webhooks/${DISCORD_ID}/${DISCORD_TOKEN}`;

/** The env the indexer runs with (installSentryScrubber reads process.env): every configured secret set. */
const PROD_ENV: NodeJS.ProcessEnv = {
  HELIUS_API_KEY: HELIUS_KEY,
  HELIUS_DEVNET_API_KEY: HELIUS_KEY,
  SUPABASE_KEY: SB_SECRET,
  SUPABASE_SERVICE_ROLE_KEY: SUPA_JWT,
  HELIUS_WEBHOOK_SECRET: WEBHOOK_SECRET,
  RPC_URL: HELIUS_RPC,
  FALLBACK_RPC_URL: PATH_RPC,
  DISCORD_ALERT_WEBHOOK: DISCORD_URL,
};

interface Shape {
  id: string;
  /** Where the indexer (or a dependency) produces this string. */
  source: string;
  text: string;
  /** Leak = every needle is on the wire (split shapes need both halves). */
  needles: string[];
  /** Overrides PROD_ENV for this shape (direct mode only; the e2e client has one env). */
  env?: NodeJS.ProcessEnv;
  /** Second half for shapes split across two fields. */
  split?: string;
}

const splitAt = 18;
const SHAPES: Shape[] = [
  { id: "helius-rpc-url", source: "web3 Connection endpoint / config.rpcUrl (shared config.js:22)", text: `request to ${HELIUS_RPC} failed, reason: socket hang up`, needles: [HELIUS_KEY] },
  { id: "helius-webhook-mgmt-url", source: "HeliusWebhookManager.ts:40 getHeliusWebhooksUrl", text: `PUT https://api-devnet.helius-rpc.com/v0/webhooks/${WEBHOOK_ID}?api-key=${HELIUS_KEY} -> 401`, needles: [HELIUS_KEY] },
  { id: "atlas-wss-url", source: "shared utils/atlas-ws.js:9 new WebSocket(HELIUS_ATLAS_WS_URL)", text: `WebSocket error wss://atlas-devnet.helius-rpc.com/?api-key=${HELIUS_KEY}: Unexpected server response: 429`, needles: [HELIUS_KEY] },
  { id: "rpc-holder-console", source: "gate log: console.log of a class holding the endpoint", text: `rpc client Holder { endpoint: '${HELIUS_RPC}' }`, needles: [HELIUS_KEY] },
  { id: "helius-key-json-field", source: "logger JSON context {apiKey}", text: JSON.stringify({ apiKey: HELIUS_KEY, cluster: "devnet" }), needles: [HELIUS_KEY] },
  { id: "logger-json-nested", source: "shared logger.js:74 JSON line whose context holds a JSON string", text: JSON.stringify({ level: "error", context: { error: JSON.stringify({ url: HELIUS_RPC }) } }), needles: [HELIUS_KEY] },
  { id: "url-encoded-helius-url", source: "RPC URL passed as a query param of another URL", text: `https://proxy.example/fwd?target=${encodeURIComponent(HELIUS_RPC)}`, needles: [HELIUS_KEY] },
  { id: "discord-webhook-url", source: "shared alerts.js POST DISCORD_ALERT_WEBHOOK", text: `fetch ${DISCORD_URL} failed: 429`, needles: [DISCORD_TOKEN] },
  { id: "supabase-jwt-bearer", source: "supabase-js Authorization header (service_role JWT)", text: `Bearer ${SUPA_JWT}`, needles: [SUPA_JWT] },
  { id: "supabase-jwt-apikey-raw", source: "supabase-js apikey header", text: SUPA_JWT, needles: [SUPA_JWT] },
  { id: "sb-secret-bearer", source: "supabase-js with new sb_secret_ key", text: `Bearer ${SB_SECRET}`, needles: [SB_SECRET] },
  { id: "bearer-in-json-body", source: "request body / logged fetch init", text: JSON.stringify({ headers: { apikey: SUPA_JWT, Authorization: `Bearer ${SUPA_JWT}` } }), needles: [SUPA_JWT] },
  { id: "base64-wrapped-jwt", source: "JWT base64-wrapped (Basic auth / encoded blob)", text: `Basic ${Buffer.from(`service_role:${SUPA_JWT}`).toString("base64")}`, needles: [Buffer.from(`service_role:${SUPA_JWT}`).toString("base64")] },
  { id: "webhook-secret-header", source: "Helius webhook Authorization header (webhook.ts:374)", text: WEBHOOK_SECRET, needles: [WEBHOOK_SECRET] },
  { id: "webhook-secret-url-encoded", source: "webhook secret URL-encoded (+ / = escaped)", text: `auth=${encodeURIComponent(WEBHOOK_SECRET)}`, needles: [encodeURIComponent(WEBHOOK_SECRET)] },
  { id: "webhook-secret-short", source: "HELIUS_WEBHOOK_SECRET under 8 chars", text: WEBHOOK_SECRET_SHORT, needles: [WEBHOOK_SECRET_SHORT], env: { ...PROD_ENV, HELIUS_WEBHOOK_SECRET: WEBHOOK_SECRET_SHORT } },
  { id: "postgres-url-password", source: "postgres:// pooler URL (DATABASE_URL; no src reader today)", text: `connect ECONNREFUSED postgresql://postgres.${SB_REF}:${PG_PASSWORD}@aws-0-us-east-1.pooler.supabase.com:6543/postgres`, needles: [PG_PASSWORD] },
  { id: "path-token-rpc-url", source: "FALLBACK_RPC_URL with the token in the path", text: `failed to get slot: ${PATH_RPC}`, needles: [PATH_TOKEN] },
  { id: "split-param-name", source: "breadcrumb message ends '?api-', data starts 'key=...'", text: "GET https://devnet.helius-rpc.com/?api-", split: `key=${HELIUS_KEY}`, needles: [HELIUS_KEY] },
  { id: "split-key-halves", source: "key itself split across message and data", text: `GET https://devnet.helius-rpc.com/?api-key=${HELIUS_KEY.slice(0, splitAt)}`, split: HELIUS_KEY.slice(splitAt), needles: [HELIUS_KEY.slice(0, splitAt), HELIUS_KEY.slice(splitAt)] },
];

// ---- event fields ---------------------------------------------------------------------------
type Event = Sentry.Event;
interface Field {
  id: string;
  put(ev: Event, v: string): void;
}
const FIELDS: Field[] = [
  { id: "exception.value", put: (ev, v) => (ev.exception!.values![0].value = v) },
  { id: "frame.vars", put: (ev, v) => (ev.exception!.values![0].stacktrace!.frames![0].vars = { url: v }) },
  { id: "breadcrumb.message", put: (ev, v) => (ev.breadcrumbs![0].message = v) },
  { id: "breadcrumb.data.url", put: (ev, v) => (ev.breadcrumbs![0].data = { url: v, method: "POST" }) },
  { id: "breadcrumb.data.arguments", put: (ev, v) => (ev.breadcrumbs![0].data = { arguments: [v], logger: "console" }) },
  { id: "request.url", put: (ev, v) => (ev.request!.url = v) },
  { id: "request.query_string", put: (ev, v) => (ev.request!.query_string = v) },
  { id: "request.headers", put: (ev, v) => (ev.request!.headers = { authorization: v, "x-api-key": v, apikey: v }) },
  { id: "request.cookies", put: (ev, v) => (ev.request!.cookies = { "sb-access-token": v }) },
  { id: "request.data", put: (ev, v) => (ev.request!.data = v) },
  { id: "extra", put: (ev, v) => (ev.extra = { error: v }) },
  { id: "contexts", put: (ev, v) => (ev.contexts = { rpc: { endpoint: v } }) },
  { id: "tags", put: (ev, v) => (ev.tags = { endpoint: v }) },
  { id: "message", put: (ev, v) => (ev.message = v) },
  { id: "user", put: (ev, v) => (ev.user = { id: v }) },
];

function baseEvent(marker: string): Event {
  return {
    level: "error",
    tags: { cell: marker },
    exception: {
      values: [
        {
          type: "Error",
          value: `${marker} base`,
          stacktrace: { frames: [{ filename: "/app/dist/services/TradeIndexer.js", function: "poll", lineno: 1, in_app: true }] },
        },
      ],
    },
    breadcrumbs: [{ category: "console", level: "error", message: `${marker} crumb`, timestamp: Date.now() / 1000 }],
    request: { method: "POST", url: "https://indexer.example/webhook" },
  };
}

/** The event for one cell: the shape's text (with a marker) in one field; split shapes put the
 * second half in the breadcrumb data (when the field is breadcrumb.message) or in extra. */
function cellEvent(shape: Shape, field: Field, marker: string): Event {
  const ev = baseEvent(marker);
  field.put(ev, `${marker} ${shape.text}`);
  if (shape.split !== undefined) {
    if (field.id === "breadcrumb.message") ev.breadcrumbs![0].data = { arguments: [shape.split] };
    else ev.extra = { ...(ev.extra ?? {}), rest: shape.split };
  }
  return ev;
}

const leaked = (wire: string, shape: Shape) => shape.needles.every((n) => wire.includes(n));

// Cells pinned as leaking under the indexer's real env (PROD_ENV). Everything else must be scrubbed.
// field "*" = every field.
// None is reachable on fd753aa: no src code base64-wraps or URL-encodes a configured secret, nothing
// reads a postgres:// URL, and the path-token / short-secret cells depend on prod env values that
// the default config does not use (FALLBACK_RPC_URL defaults to api.devnet.solana.com).
const KNOWN_GAPS: Record<string, string[]> = {
  // configuredSecrets matches literals only; the base64 form of the JWT is a different string.
  "base64-wrapped-jwt": ["*"],
  // configuredSecrets extracts only ?api-key= from RPC_URL/FALLBACK_RPC_URL, not a path token.
  "path-token-rpc-url": ["*"],
  // No pattern for URL userinfo passwords and no env name for a DB URL.
  "postgres-url-password": ["*"],
  // A base64 secret's + / = change under encodeURIComponent; only the raw literal is matched.
  "webhook-secret-url-encoded": ["*"],
  // configuredSecrets drops values under 8 chars.
  "webhook-secret-short": ["*"],
};

const isKnownGap = (shape: string, field: string) => (KNOWN_GAPS[shape] ?? []).some((f) => f === "*" || f === field);

interface Cell {
  shape: string;
  field: string;
  direct: boolean; // leaked, scrubDeep with PROD_ENV secrets (or the shape's env)
  patternsOnly: boolean; // leaked, scrubDeep with no configured secrets
  e2e?: boolean; // leaked on the wire through the real Sentry client (PROD_ENV)
  e2eFieldArrived?: boolean;
}
const cells: Cell[] = [];

// ---- stub ingest ----------------------------------------------------------------------------
const servers: http.Server[] = [];
afterAll(() => servers.forEach((s) => s.close()));
function listen(handler: http.RequestListener): Promise<http.Server> {
  return new Promise((resolve) => {
    const s = http.createServer(handler);
    s.listen(0, "127.0.0.1", () => resolve(s));
  });
}
const port = (s: http.Server) => (s.address() as AddressInfo).port;
const envelopes: string[] = [];

describe("sentryScrub vs the real shapes of indexer secrets", () => {
  it("direct: scrubDeep over every shape x field, with the prod env and with patterns only", () => {
    for (const shape of SHAPES) {
      const prodSecrets = configuredSecrets(shape.env ?? PROD_ENV);
      for (const field of FIELDS) {
        const marker = `M${cells.length}X`;
        const direct = JSON.stringify(scrubDeep(cellEvent(shape, field, marker), prodSecrets));
        const patternsOnly = JSON.stringify(scrubDeep(cellEvent(shape, field, marker), []));
        // Control: unscrubbed, the needle is in the event (the placement reaches the payload).
        expect(leaked(JSON.stringify(cellEvent(shape, field, marker)), shape)).toBe(true);
        cells.push({ shape: shape.id, field: field.id, direct: leaked(direct, shape), patternsOnly: leaked(patternsOnly, shape) });
      }
    }
    expect(SHAPES.length).toBeGreaterThanOrEqual(12);
    const unexpected = cells.filter((c) => c.direct && !isKnownGap(c.shape, c.field)).map((c) => `${c.shape} @ ${c.field}`);
    const closed = cells.filter((c) => !c.direct && isKnownGap(c.shape, c.field)).map((c) => `${c.shape} @ ${c.field}`);
    expect.soft(unexpected, "new leaks").toEqual([]);
    expect.soft(closed, "known gaps now scrubbed: update KNOWN_GAPS").toEqual([]);
  });

  it("e2e: the same events through shared's initSentry + installSentryScrubber(prod env) to a stub ingest", async () => {
    const ingest = await listen((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        const body = Buffer.concat(chunks);
        envelopes.push((req.headers["content-encoding"] === "gzip" ? gunzipSync(body) : body).toString("utf8"));
        res.end("{}");
      });
    });
    servers.push(ingest);
    process.env.SENTRY_DSN = `http://FAKESENTRYPUB7@127.0.0.1:${port(ingest)}/1`;
    initSentry("indexer");
    expect(installSentryScrubber(PROD_ENV)).toBe(true);

    const ids = new Map<number, string>();
    let i = 0;
    for (const shape of SHAPES) {
      for (const field of FIELDS) {
        const idx = i++;
        if (shape.env) continue; // one client, one env: per-shape envs are direct-only
        ids.set(idx, Sentry.captureEvent(cellEvent(shape, field, `M${idx}X`)));
        // The node transport buffers at most 64 events and drops the rest: drain in batches.
        if (ids.size % 30 === 0) expect(await Sentry.flush(60_000)).toBe(true);
      }
    }
    expect(await Sentry.flush(60_000)).toBe(true);
    const wire = envelopes.join("\n");
    for (const [idx, id] of ids) {
      const env = envelopes.find((e) => e.includes(`"event_id":"${id}"`));
      expect(env, `envelope for cell ${idx}`).toBeDefined();
      const shape = SHAPES.find((s) => s.id === cells[idx].shape)!;
      cells[idx].e2e = leaked(env!, shape);
      cells[idx].e2eFieldArrived = env!.includes(`M${idx}X `) || cells[idx].field === "breadcrumb.data.url"; // url breadcrumbs keep the marker too
    }
    // The wire agrees with the direct run in every cell.
    const disagree = cells.filter((c) => c.e2e !== undefined && c.e2e !== c.direct).map((c) => `${c.shape} @ ${c.field}: e2e=${c.e2e} direct=${c.direct}`);
    expect.soft(disagree).toEqual([]);
    expect(wire.length).toBeGreaterThan(0);
  }, 120_000);

  it("e2e: a real incoming request's Authorization/apikey/cookie headers, as Sentry attaches them itself", async () => {
    const before = envelopes.length;
    let eventId = "";
    const app = await listen((req, res) => {
      eventId = captureException(new Error("webhook insert failed"), { tags: { context: "webhook-insert-failure" } });
      res.end("ok");
    });
    servers.push(app);
    await fetch(`http://127.0.0.1:${port(app)}/webhook?api-key=${HELIUS_KEY}`, {
      method: "POST",
      headers: { authorization: WEBHOOK_SECRET, apikey: SUPA_JWT, "x-supabase-auth": `Bearer ${SB_SECRET}`, cookie: `sb-access-token=${SUPA_JWT}` },
      body: "{}",
    });
    expect(await Sentry.flush(30_000)).toBe(true);
    const env = envelopes.slice(before).find((e) => e.includes(`"event_id":"${eventId}"`));
    expect(env).toBeDefined();
    // Sentry did attach request data (else this cell proves nothing).
    expect(env).toContain('"request"');
    for (const s of [HELIUS_KEY, WEBHOOK_SECRET, SUPA_JWT, SB_SECRET]) expect.soft(env!.includes(s)).toBe(false);
  }, 60_000);

  afterAll(() => {
    const out = process.env.SCRUB_REALSHAPES_TABLE;
    if (!out) return;
    const yn = (leak: boolean | undefined) => (leak === undefined ? "-" : leak ? "**NO**" : "yes");
    const lines = ["| shape | source | field | scrubbed (prod env, e2e) | scrubbed (prod env, direct) | scrubbed (patterns only) |", "|---|---|---|---|---|---|"];
    for (const c of cells) {
      const s = SHAPES.find((x) => x.id === c.shape)!;
      lines.push(`| ${c.shape} | ${s.source} | ${c.field} | ${yn(c.e2e)} | ${yn(c.direct)} | ${yn(c.patternsOnly)} |`);
    }
    writeFileSync(out, lines.join("\n") + "\n");
  });
});
