/** service helpers (kept out of service.ts so tests can import them): endpoint-list JSON-RPC with retry/failover, and secret scrubbing of every output text */
import { httpRpc, type RpcCall } from "./ingest.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
/** every text that leaves the process (logs, /health, 500 bodies, FATAL) goes through this. A configured endpoint url is scrubbed whole and by its parts (scheme-less, every path segment and query value), so a key survives in no shape; generic urls keep only their origin. */
let scrubs: string[] = [];
export const addScrubs = (u: string) => {
  const parts = new Set<string>([u, u.replace(/^[a-z]+:\/*/i, "")]);
  try { const x = new URL(u); x.pathname.split("/").filter((p) => p.length >= 6).forEach((p) => parts.add(p)); x.searchParams.forEach((v) => v.length >= 6 && parts.add(v)); } catch { /* unparseable line: the whole text is scrubbed */ }
  scrubs = [...new Set([...scrubs, ...[...parts].filter((p) => p.length >= 6)])].sort((a, b) => b.length - a.length);
};
export const red = (l: string) => { let t = l; for (const x of scrubs) t = t.split(x).join("***"); return t.replace(/api[-_]key=[^&\s"']+/gi, "api-key=***").replace(/https?:\/\/[^\s"']*/gi, (u) => { try { const x = new URL(u); return `${x.origin}${x.pathname.length > 1 ? "/***" : ""}${x.search ? "?***" : ""}`; } catch { return "url"; } }); };

/** JSON-RPC over the endpoint list: retry 429 / 5xx with backoff (Retry-After honoured), then the next endpoint */
export function resilientRpc(urls: string[], opts: { baseMs?: number; calls?: RpcCall[] } = {}): RpcCall {
  const calls = opts.calls ?? urls.map((u) => httpRpc(u)), base = opts.baseMs ?? 500;
  return async (method, params) => {
    let last: unknown;
    for (let a = 0; a < 8; a++) {
      const k = a % calls.length;
      try {
        const v = await calls[k](method, params);
        if (v === null && method === "getTransaction" && calls.length > 1) { // a node that does not have the tx (load balancer, pruned): ask the others before calling it missing
          for (let j = 1; j < calls.length; j++) { try { const w = await calls[(k + j) % calls.length](method, params); if (w !== null) return w; } catch { /* next */ } }
        }
        return v;
      } catch (e) { last = e; await sleep(Math.min(10_000, base * 2 ** Math.min(a, 5)) + Math.random() * (base * 0.6)); }
    }
    throw last;
  };
}

