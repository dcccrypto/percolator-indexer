/**
 * Cold vs warm lot_exp cache on the REAL startup backfill path (J-20261212-IDX-REPORT-COLDLOTBACKFILLDEVNET). REPORT ONLY.
 * Adapted from IDX-REPORT-LOTSCALECOLDPOLLREAL/harness/driver.mts.
 *
 * One FRESH node process = one startup. The real dist TradeIndexerPolling runs backfill() once (the startup path:
 * runBackfill -> indexTradesForSlab(slab, BACKFILL_SIGNATURES=100)), nothing else (no poll loop, no StatsCollector).
 * Chain: the fake JSON-RPC (fakeRpc.ts) reveals every recorded devnet tx up to the window's cutoff (= "the process
 * started right after this tx"), so the backfill's newest-100 window of the market is a real slice of its history.
 * Market accounts are the LIVE devnet bytes (live.json). Store: real PostgREST -> scratch PG16 with every migration.
 *   CLB_MODE=cold : lot_exp cache empty at start (asserted).
 *   CLB_MODE=warm : the cache is primed first with noteLotExps(market, live bytes), exactly what a StatsCollector sweep does.
 */
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import http from "node:http";
import { FakeRpc } from "./fakeRpc";

const env = process.env;
const WT = env.CLB_WT!;
const OUT = env.CLB_OUT!;
const WRAPPER = env.PROGRAM_ID!;
const MODE = env.CLB_MODE!;
const MARKET = env.CLB_MARKET!;
const CUTOFF = env.CLB_CUTOFF!; // signature: reveal every corpus tx up to and including it (chrono order)

const proxy = http.createServer((req, res) => {
  const path = (req.url ?? "/").replace(/^\/rest\/v1/, "") || "/";
  const up = http.request({ host: "127.0.0.1", port: Number(env.CLB_PREST_PORT), path, method: req.method, headers: { ...req.headers, host: `127.0.0.1:${env.CLB_PREST_PORT}` } }, (r) => {
    res.writeHead(r.statusCode ?? 502, r.headers);
    r.pipe(res);
  });
  up.on("error", () => { res.writeHead(502); res.end(); });
  req.pipe(up);
});
proxy.keepAliveTimeout = 60_000;
await new Promise<void>((ok) => proxy.listen(Number(env.CLB_PROXY_PORT), "127.0.0.1", ok));

const TX = new Map<string, { t: any; text: string }>();
for (const f of readdirSync(env.CLB_TXDIR!)) {
  if (!f.endsWith(".json") || f.startsWith("_")) continue;
  const text = readFileSync(`${env.CLB_TXDIR}/${f}`, "utf8");
  const t = JSON.parse(text);
  if (t?.transaction) TX.set(f.slice(0, -5), { t, text });
}
const chrono = [...TX.keys()].sort((a, b) => TX.get(a)!.t.slot - TX.get(b)!.t.slot || a.localeCompare(b));
const keysOf = (t: any): string[] => [
  ...(t.transaction.message.accountKeys ?? []).map((k: any) => (typeof k === "string" ? k : k.pubkey)),
  ...(t.meta?.loadedAddresses?.writable ?? []), ...(t.meta?.loadedAddresses?.readonly ?? []),
];
const rpc = new FakeRpc();
await rpc.start();
for (const s of chrono) { const { t, text } = TX.get(s)!; rpc.txs.set(s, { sig: s, slot: t.slot, blockTime: t.blockTime ?? null, err: t.meta?.err ?? null, keys: keysOf(t), parsed: text }); }
const chain = JSON.parse(readFileSync(env.CLB_CHAIN!, "utf8")) as { accounts: [string, string][]; mints: [string, { owner: string; data: string }][]; parsed: [string, unknown][] };
for (const [k, b64] of chain.accounts) rpc.accounts.set(k, { owner: WRAPPER, data: Buffer.from(b64, "base64"), createdRound: 0 });
for (const [k, m] of chain.mints) rpc.accounts.set(k, { owner: m.owner, data: Buffer.from(m.data, "base64"), createdRound: 0 });
for (const [k, v] of chain.parsed) rpc.parsedAccounts.set(k, v);
// live devnet market bytes override the recorded ones
const live = JSON.parse(readFileSync(env.CLB_LIVE!, "utf8")) as { accounts: { market: string; owner: string; b64: string }[] };
for (const a of live.accounts) rpc.accounts.set(a.market, { owner: a.owner, data: Buffer.from(a.b64, "base64"), createdRound: 0 });
const liveBytes = Buffer.from(live.accounts.find((a) => a.market === MARKET)!.b64, "base64");
for (const a of live.accounts) rpc.watched.add(a.market);

const cut = chrono.indexOf(CUTOFF);
if (cut < 0) throw new Error("cutoff sig not in corpus");
rpc.beginRound(1);
rpc.reveal(chrono.slice(0, cut + 1));

const { TradeIndexerPolling } = await import(`${WT}/dist/services/TradeIndexer.js`);
const lotScale = await import(`${WT}/dist/parsers/lotScale.js`);
const { getSupabase } = await import(`${WT}/node_modules/@percolatorct/shared/dist/index.js`);
const coldAtStart = [0, 1, 2, 3].map((a) => lotScale.knownLotExp(MARKET, a) ?? null);
if (coldAtStart.some((x) => x !== null)) throw new Error("cache not cold at process start");
if (MODE === "warm") lotScale.noteLotExps(MARKET, liveBytes);
const atBackfillStart = [0, 1, 2, 3].map((a) => lotScale.knownLotExp(MARKET, a) ?? null);

const logLines: string[] = [];
for (const k of ["log", "warn", "error", "info"] as const) {
  const orig = (console as any)[k].bind(console);
  (console as any)[k] = (...a: unknown[]) => {
    const line = a.map((x) => (typeof x === "string" ? x : JSON.stringify(x))).join(" ");
    if (/holding the cursor|lot_exp|will be retried|SKIPPING|Failed to process|Backfill|backfill/i.test(line)) logLines.push(line.slice(0, 400));
    orig(...a);
  };
}
// the backfill's own window, as the node serves it to getSignaturesForAddress(limit 100)
const windowSigs = chrono.slice(0, cut + 1).filter((s) => rpc.txs.get(s)!.keys.includes(MARKET)).reverse().slice(0, 100);

const idx = new TradeIndexerPolling() as any;
idx._running = true;
const t0 = Date.now();
await idx.backfill();
const wallMs = Date.now() - t0;
idx._running = false;

const all: any[] = [];
for (let from = 0; ; from += 1000) {
  const { data, error } = await getSupabase().from("trades").select("*").order("id", { ascending: true }).range(from, from + 999);
  if (error) throw new Error(error.message);
  all.push(...data);
  if (data.length < 1000) break;
}
writeFileSync(OUT, JSON.stringify({
  mode: MODE, market: MARKET, cutoff: CUTOFF, base: env.CLB_BASE ?? null, hasBackfilled: idx.hasBackfilled, wallMs,
  coldAtStart, atBackfillStart, lotAfter: [0, 1, 2, 3].map((a) => lotScale.knownLotExp(MARKET, a) ?? null),
  windowSigs, slabReads: rpc.slabReads, calls: rpc.calls, sigFetches: Object.keys(rpc.sigFetches).length, logLines,
  tradesRows: all.length, trades: all,
}, null, 1));
await rpc.stop();
proxy.closeAllConnections?.(); proxy.close();
process.exit(0);
