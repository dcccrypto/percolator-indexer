// Proposed failing test (not in tests/; copy to tests/lib/ with the fix). The connection the trade indexer paces is a
// real web3 Connection built without `disableRetryOnRateLimit` (rpcDeadline.ts withDeadlineFetch, shared getConnection),
// so web3 retries an HTTP 429 itself (5 attempts, 500/1000/2000/4000 ms) underneath the limiter. The limiter never sees
// those 429s: its backoff does not start, the shared slot is not pushed out, and the retries go out unpaced.
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, beforeAll, expect, it } from "vitest";
import { Connection, PublicKey } from "@solana/web3.js";
import { RpcLimiter, paceConnection } from "../../src/lib/rpcLimiter.js";
import { deadlineFetch } from "../../src/lib/rpcDeadline.js";

let server: Server;
let url = "";
let hits: number[] = [];
let fail429 = 0;

beforeAll(async () => {
  server = createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      hits.push(Date.now());
      const id = JSON.parse(body).id;
      if (fail429 > 0) {
        fail429--;
        res.writeHead(429, { "content-type": "application/json" });
        res.end(JSON.stringify({ jsonrpc: "2.0", error: { code: 429, message: "Too many requests for a specific RPC call" }, id }));
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", result: [], id }));
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", () => r()));
  url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});
afterAll(() => new Promise<void>((r) => server.close(() => r())));

it("an HTTP 429 on the indexer's real Connection reaches the limiter (backoff + shared slot push)", async () => {
  hits = [];
  fail429 = 1;
  // Same construction as rpcDeadline.ts withDeadlineFetch (commitment + deadline fetch, no disableRetryOnRateLimit).
  const conn = new Connection(url, { commitment: "confirmed", fetch: deadlineFetch(30_000) as never });
  const limiter = new RpcLimiter({ minIntervalMs: 125 });
  const paced = paceConnection(conn, limiter);
  await paced.getSignaturesForAddress(new PublicKey("11111111111111111111111111111111"), { limit: 1 });
  expect(hits.length).toBe(2); // one 429, one success
  // Fails on fd753aa: rateLimited is 0 because web3 swallowed the 429 and retried after its own 500 ms, unpaced.
  expect(limiter.rateLimited).toBe(1);
}, 20_000);
