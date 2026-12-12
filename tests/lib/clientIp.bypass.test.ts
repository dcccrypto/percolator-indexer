/**
 * Can a webhook caller rotate (or collapse) its rate-limit key? Probe of S3-C11 `clientIp`
 * at fd753aa, driving the real exported functions and, for header joining, the real
 * @hono/node-server + Hono stack over a raw TCP socket.
 *
 * Threat model: TRUSTED_PROXY_DEPTH equals the real number of proxies, each of which APPENDS
 * the peer it saw to X-Forwarded-For. Everything to the left of those appended hops is
 * caller-written. A bypass = the caller choosing the key (rotation -> unlimited buckets) or
 * forcing many callers into one shared key (one flooder 429s Helius).
 *
 * Parity: `launchGetClientIp` is a frozen copy of percolator-launch feat/v22-app 111c059a
 * app/lib/get-client-ip.ts (depth and headers passed in instead of read from env/NextRequest).
 * The two intentionally differ on fallbacks; those cases are pinned below.
 */
import { readFileSync } from "node:fs";
import { connect } from "node:net";
import { isIPv4, isIPv6 } from "node:net";
import { join } from "node:path";
import type { AddressInfo } from "node:net";
import { Hono } from "hono";
import { serve } from "@hono/node-server";
import { getConnInfo } from "@hono/node-server/conninfo";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { clientIp, trustedProxyDepth, UNKNOWN_IP } from "../../src/lib/clientIp.js";
import { createWebhookRateLimiter } from "../../src/lib/webhookRateLimiter.js";

const h = (headers: Record<string, string>) => (n: string) => headers[n.toLowerCase()];
const SOCK = "10.9.0.1"; // the edge proxy's address as the origin sees it

/** A proxy that appends the peer it saw to whatever X-Forwarded-For the caller sent. */
const viaEdge = (callerXff: string | undefined, clientAddr: string) =>
  callerXff === undefined ? clientAddr : `${callerXff}, ${clientAddr}`;

/** Frozen copy of percolator-launch feat/v22-app 111c059a app/lib/get-client-ip.ts. */
function launchGetClientIp(headers: Record<string, string>, PROXY_DEPTH: number): string {
  const isValidIp = (s: string) => isIPv4(s) || isIPv6(s);
  if (PROXY_DEPTH === 0) return "unknown";
  const forwarded = headers["x-forwarded-for"];
  if (forwarded) {
    const ips = forwarded.split(",").map((s) => s.trim()).filter(Boolean);
    if (ips.length > 0) {
      const clientIdx = Math.max(0, ips.length - PROXY_DEPTH);
      const candidate = ips[clientIdx];
      if (candidate && isValidIp(candidate)) return candidate;
    }
  }
  const realIp = headers["x-real-ip"];
  if (realIp && isValidIp(realIp)) return realIp;
  return "unknown";
}

// ---- real Hono + node-server, keyed exactly as src/index.ts:64-75 ----
let port = 0;
let server: ReturnType<typeof serve>;
const seenKeys: string[] = [];

function makeApp(depth: number, maxRequests: number) {
  const app = new Hono();
  const limiter = createWebhookRateLimiter({
    maxRequests,
    windowMs: 60_000,
    keyOf: (c) => {
      let remoteAddress: string | undefined;
      try {
        remoteAddress = getConnInfo(c).remote.address;
      } catch {
        remoteAddress = undefined;
      }
      const k = clientIp({ header: (n) => c.req.header(n), remoteAddress, depth });
      seenKeys.push(k);
      return k;
    },
  });
  app.use("/webhook/trades", limiter.middleware);
  app.post("/webhook/trades", (c) => c.json({ xff: c.req.header("x-forwarded-for") ?? null }));
  return { app, limiter };
}
let live: ReturnType<typeof makeApp>;

/** Raw HTTP/1.1 so the request can carry the same header line twice. */
function rawPost(headerLines: string[]): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const s = connect(port, "127.0.0.1");
    let buf = "";
    s.on("data", (d) => (buf += d.toString()));
    s.on("error", reject);
    s.on("end", () => {
      const status = Number(buf.split(" ")[1]);
      resolve({ status, body: buf.slice(buf.indexOf("\r\n\r\n") + 4) });
    });
    s.write(
      ["POST /webhook/trades HTTP/1.1", "Host: x", "Connection: close", "Content-Length: 0", ...headerLines, "", ""].join("\r\n"),
    );
  });
}

beforeAll(async () => {
  live = makeApp(1, 3);
  await new Promise<void>((r) => {
    server = serve({ fetch: live.app.fetch, port: 0, hostname: "127.0.0.1" }, (info: AddressInfo) => {
      port = info.port;
      r();
    });
  });
});
afterAll(() => new Promise<void>((r) => server.close(() => r())));

describe("(1) repeated X-Forwarded-For header lines", () => {
  it("Node (incoming.headers, read by node-server + Hono) joins two lines with ', ' in arrival order; the last line's last hop is the key", async () => {
    seenKeys.length = 0;
    const r = await rawPost(["X-Forwarded-For: 6.6.6.6", "X-Forwarded-For: 1.1.1.1, 203.0.113.7"]);
    expect(r.status).toBe(200);
    expect(JSON.parse(r.body).xff).toBe("6.6.6.6, 1.1.1.1, 203.0.113.7");
    expect(seenKeys).toEqual(["203.0.113.7"]);
  });

  it("an edge that appends a new last line keeps the key; caller rotating its own lines cannot", async () => {
    seenKeys.length = 0;
    const statuses: number[] = [];
    for (let i = 0; i < 6; i++) {
      // caller sends two rotated lines; edge appends its observed peer as a NEW last line
      const r = await rawPost([`X-Forwarded-For: 7.7.7.${i}`, `X-Forwarded-For: 8.8.8.${i}`, "X-Forwarded-For: 198.51.100.66"]);
      statuses.push(r.status);
    }
    expect(new Set(seenKeys)).toEqual(new Set(["198.51.100.66"]));
    expect(statuses).toEqual([200, 200, 200, 429, 429, 429]); // limit 3: rotation buys nothing
    // A different real client (Helius) behind the same edge is unaffected by that flood.
    expect((await rawPost(["X-Forwarded-For: 9.9.9.9, 203.0.113.50"])).status).toBe(200);
  });

  it("ONLY an edge that inserts its line BEFORE the caller's would hand the key to the caller (edge assumption, not code)", async () => {
    seenKeys.length = 0;
    for (const i of [1, 2, 3, 4]) await rawPost(["X-Forwarded-For: 198.51.100.77", `X-Forwarded-For: 5.5.5.${i}`]);
    expect(new Set(seenKeys).size).toBe(4);
  });
});

describe("(2) IPv6 forms at depth 1", () => {
  const key = (hop: string) => clientIp({ header: h({ "x-forwarded-for": viaEdge("6.6.6.6", hop) }), remoteAddress: SOCK, depth: 1 });
  it.each([
    ["2001:db8::1", "2001:db8::1"],
    ["2001:DB8::1", "2001:DB8::1"], // not canonicalised: a distinct key from the lower-case spelling
    ["::ffff:203.0.113.7", "::ffff:203.0.113.7"], // IPv4-mapped is a distinct key from 203.0.113.7
    ["fe80::1%eth0", "fe80::1%eth0"], // zone id accepted verbatim (node isIPv6 = true)
    ["[2001:db8::1]:443", SOCK], // bracketed host:port is not an IP -> socket fallback
    ["[2001:db8::1]", SOCK],
    ["203.0.113.7:443", SOCK],
  ])("edge-appended hop %j -> key %j", (hop, want) => {
    expect(key(hop)).toBe(want);
  });

  it("caller-written IPv6 spellings / zone ids left of the edge hop never reach the key", () => {
    const keys = new Set(
      ["fe80::1%a", "fe80::1%b", "::ffff:1.2.3.4", "2001:DB8::9", "[::1]:1"].map((x) =>
        clientIp({ header: h({ "x-forwarded-for": viaEdge(x, "203.0.113.7") }), remoteAddress: SOCK, depth: 1 }),
      ),
    );
    expect([...keys]).toEqual(["203.0.113.7"]);
  });
});

describe("(3) whitespace and empty entries", () => {
  it.each([
    [" , ,6.6.6.6,,", "203.0.113.7"],
    ["\t6.6.6.6\t", "203.0.113.7"],
    ["", "203.0.113.7"],
    [",,,,,,,,,,", "203.0.113.7"],
  ])("caller wrote %j; edge appended 203.0.113.7 -> key 203.0.113.7", (callerXff, want) => {
    expect(clientIp({ header: h({ "x-forwarded-for": viaEdge(callerXff, "203.0.113.7") }), remoteAddress: SOCK, depth: 1 })).toBe(want);
    expect(clientIp({ header: h({ "x-forwarded-for": viaEdge(viaEdge(callerXff, "203.0.113.7"), "10.0.0.2") }), remoteAddress: SOCK, depth: 2 })).toBe(want);
  });

  it("empties cannot shorten the chain: filter(Boolean) only drops entries, the appended hops stay rightmost", () => {
    // depth 2: caller tries trailing commas to shift the peel; proxies append C then P1
    const xff = viaEdge(viaEdge("6.6.6.6,,,", "203.0.113.7"), "10.0.0.2");
    expect(clientIp({ header: h({ "x-forwarded-for": xff }), remoteAddress: SOCK, depth: 2 })).toBe("203.0.113.7");
  });
});

describe("(4) chain exactly depth long vs depth+1", () => {
  it.each([1, 2, 3, 8])("depth %i: exactly depth hops -> leftmost (= the client as the first proxy saw it); depth+1 -> same key", (d) => {
    const hops = Array.from({ length: d }, (_, i) => (i === 0 ? "203.0.113.7" : `10.0.0.${i}`));
    const exact = clientIp({ header: h({ "x-forwarded-for": hops.join(", ") }), remoteAddress: SOCK, depth: d });
    const plusSpoof = clientIp({ header: h({ "x-forwarded-for": ["6.6.6.6", ...hops].join(", ") }), remoteAddress: SOCK, depth: d });
    expect(exact).toBe("203.0.113.7");
    expect(plusSpoof).toBe("203.0.113.7");
  });

  it("depth-1 hops (a proxy was bypassed or depth too high) fail closed to the socket, so rotation yields one key", () => {
    const keys = new Set(
      ["1.1.1.1", "2.2.2.2", "3.3.3.3"].map((x) => clientIp({ header: h({ "x-forwarded-for": x }), remoteAddress: SOCK, depth: 2 })),
    );
    expect([...keys]).toEqual([SOCK]);
  });
});

describe("(5) depth 0 / missing remoteAddress", () => {
  it("depth 0 + no remoteAddress -> every caller shares 'unknown-ip', and a shared key lets one flooder 429 the rest", async () => {
    const keys = new Set(
      ["1.1.1.1", "2.2.2.2", undefined].map((x) =>
        clientIp({ header: h(x ? { "x-forwarded-for": x } : {}), remoteAddress: undefined, depth: 0 }),
      ),
    );
    expect([...keys]).toEqual([UNKNOWN_IP]);

    const lim = createWebhookRateLimiter({ maxRequests: 2, windowMs: 60_000, keyOf: () => UNKNOWN_IP });
    const app = new Hono();
    app.use("*", lim.middleware);
    app.post("*", (c) => c.text("ok"));
    for (let i = 0; i < 2; i++) await app.request("/", { method: "POST" }); // flooder
    expect((await app.request("/", { method: "POST" })).status).toBe(429); // "Helius"
  });

  it("depth 0 behind a real proxy collapses everyone onto the proxy socket address (same shared-bucket hazard)", () => {
    const keys = new Set(
      ["203.0.113.7", "6.6.6.6"].map((x) => clientIp({ header: h({ "x-forwarded-for": x }), remoteAddress: SOCK, depth: 0 })),
    );
    expect([...keys]).toEqual([SOCK]);
  });

  it("production never runs at depth 0 by default: unset/blank/invalid TRUSTED_PROXY_DEPTH is 1", () => {
    for (const raw of [undefined, "", "  ", "x", "-1", "9"]) expect(trustedProxyDepth(raw, () => {})).toBe(1);
  });

  it("over a real socket getConnInfo returns the peer address, so 'unknown-ip' needs a missing peer (plus depth 0 or no valid chosen hop)", async () => {
    seenKeys.length = 0;
    const d0 = makeApp(0, 100);
    const srv = await new Promise<ReturnType<typeof serve>>((r) => {
      const s = serve({ fetch: d0.app.fetch, port: 0, hostname: "127.0.0.1" }, (info: AddressInfo) => {
        const prev = port;
        port = info.port;
        rawPost(["X-Forwarded-For: 6.6.6.6"]).then(() => {
          port = prev;
          r(s);
        });
      });
    });
    await new Promise<void>((r) => srv.close(() => r()));
    expect(seenKeys).toEqual(["127.0.0.1"]);
  });
});

describe("(6) the webhook route passes the right inputs to clientIp", () => {
  const src = readFileSync(join(__dirname, "..", "..", "src", "index.ts"), "utf8");
  it("PROXY_DEPTH comes from TRUSTED_PROXY_DEPTH via trustedProxyDepth, parsed once", () => {
    expect(src).toMatch(/const PROXY_DEPTH = trustedProxyDepth\(process\.env\.TRUSTED_PROXY_DEPTH,/);
  });
  it("keyOf passes the Hono header getter, the socket peer from getConnInfo, and PROXY_DEPTH", () => {
    expect(src).toMatch(/remoteAddress = getConnInfo\(c\)\.remote\.address;/);
    expect(src).toMatch(/return clientIp\(\{ header: \(n\) => c\.req\.header\(n\), remoteAddress, depth: PROXY_DEPTH \}\);/);
    expect(src).toMatch(/import \{ getConnInfo \} from "@hono\/node-server\/conninfo";/);
  });
  it("the limiter is mounted on /webhook/trades and nothing else reads x-forwarded-for / x-real-ip", () => {
    expect(src).toMatch(/app\.use\("\/webhook\/trades", rateLimiter\);/);
    // code only: the one mention of X-Forwarded-For in index.ts is a comment
    const code = src.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");
    expect(code.match(/x-forwarded-for|x-real-ip/gi) ?? []).toEqual([]);
    expect(code.match(/clientIp\(/g)).toHaveLength(1);
  });
});

describe("parity with percolator-launch get-client-ip (feat/v22-app 111c059a)", () => {
  const cases: Array<[string, Record<string, string>, number, string | undefined]> = [
    ["spoof + edge hop, d1", { "x-forwarded-for": "6.6.6.6, 203.0.113.7" }, 1, SOCK],
    ["two hops, d2", { "x-forwarded-for": "6.6.6.6, 203.0.113.7, 10.0.0.1" }, 2, SOCK],
    ["IPv6 hop", { "x-forwarded-for": "1.1.1.1, 2001:db8::1" }, 1, SOCK],
    ["mapped hop", { "x-forwarded-for": "1.1.1.1, ::ffff:203.0.113.7" }, 1, SOCK],
    ["zone hop", { "x-forwarded-for": "1.1.1.1, fe80::1%eth0" }, 1, SOCK],
    ["empties", { "x-forwarded-for": " , ,6.6.6.6,, 203.0.113.7" }, 1, SOCK],
    ["exact depth", { "x-forwarded-for": "203.0.113.7, 10.0.0.1" }, 2, SOCK],
    ["depth+1", { "x-forwarded-for": "6.6.6.6, 203.0.113.7, 10.0.0.1" }, 2, SOCK],
  ];
  it.each(cases)("same key: %s", (_n, headers, d, sock) => {
    expect(clientIp({ header: h(headers), remoteAddress: sock, depth: d })).toBe(launchGetClientIp(headers, d));
  });

  // Intentional divergences: the indexer fails closed to the socket; launch clamps / trusts x-real-ip.
  it("short chain: launch clamps to ips[0] (caller-written, rotatable); indexer uses the socket", () => {
    const hdr = (x: string) => ({ "x-forwarded-for": x });
    expect(new Set(["1.1.1.1", "2.2.2.2"].map((x) => launchGetClientIp(hdr(x), 2))).size).toBe(2);
    expect(new Set(["1.1.1.1", "2.2.2.2"].map((x) => clientIp({ header: h(hdr(x)), remoteAddress: SOCK, depth: 2 }))).size).toBe(1);
  });
  it("non-IP chosen hop: launch falls back to caller-writable x-real-ip; indexer uses the socket", () => {
    const hdr = (x: string) => ({ "x-forwarded-for": "1.1.1.1, [2001:db8::1]:443", "x-real-ip": x });
    expect(new Set(["7.7.7.1", "7.7.7.2"].map((x) => launchGetClientIp(hdr(x), 1))).size).toBe(2);
    expect(new Set(["7.7.7.1", "7.7.7.2"].map((x) => clientIp({ header: h(hdr(x)), remoteAddress: SOCK, depth: 1 }))).size).toBe(1);
  });
  it("depth 0: launch -> 'unknown' for all; indexer -> socket address ('unknown-ip' only without one)", () => {
    expect(launchGetClientIp({ "x-forwarded-for": "1.1.1.1" }, 0)).toBe("unknown");
    expect(clientIp({ header: h({ "x-forwarded-for": "1.1.1.1" }), remoteAddress: SOCK, depth: 0 })).toBe(SOCK);
  });
  it("trustedProxyDepth: same accept/reject set as launch's parser", () => {
    const launchDepth = (raw: string | undefined) => {
      const v = raw?.trim() ?? "";
      if (v === "") return 1;
      if (/^\d+$/.test(v) && Number(v) <= 8) return Number(v);
      return 1;
    };
    for (const raw of [undefined, "", " 2 ", "01", "0", "8", "9", "-1", "1.5", "abc", "1e1", "0x2", "２"]) {
      expect(trustedProxyDepth(raw, () => {})).toBe(launchDepth(raw));
    }
  });
});
