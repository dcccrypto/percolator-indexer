/** Replay recorded chain data into the store and return every row and every API answer, for an old-vs-new comparison (replay-dump.ts writes it, tests/lean/readPathGolden.test.ts checks it against digests made by the code before data-path-1224).
 *  1. tests/fixtures/lean/journey (classic Core, recorded real transactions) through recordLeanTransaction
 *  2. tests/lean/fixtures/rewrite-world.json (rewrite-v1, real transactions of the pinned programs) through the live loop on a growing fake chain
 *  Time is fixed, so two runs of the same code give the same file. */
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { createApi } from "../../src/lean/api.js";
import { recordLeanTransaction } from "../../src/services/leanRecorder.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";

const root = new URL("../..", import.meta.url).pathname;

export async function dump(store: LocalLeanStore, data: MarketData | null, indexer: any, label: string, now: number) {
  const tables: Record<string, unknown> = {};
  const all = (sql: string) => store.db.prepare(sql).all();
  tables.trades = all("SELECT tx_signature, leg_index, slab_address, trader, side, size, price, fee, is_liquidation, created_at, kind, row FROM trades ORDER BY tx_signature, leg_index, slab_address");
  tables.events = all("SELECT signature, ix_index, inner_index, kind, slab_address, actor, subject, amount, slot, block_time, row FROM lean_events ORDER BY signature, ix_index, inner_index, kind");
  tables.markets = (all("SELECT slab_address, status, row FROM markets ORDER BY slab_address"));
  tables.lp = all("SELECT signature, ix_index, row FROM lp_vault_events ORDER BY signature, ix_index");
  tables.seen = all("SELECT signature, slot FROM seen ORDER BY signature");
  tables.meta = all("SELECT k, v FROM meta WHERE k NOT IN ('backfilled','catchup','winddown_close_v2','liquidation_scope_v3','lastSkip') ORDER BY k");
  if (data) { tables.candles = all("SELECT * FROM candles_1m ORDER BY market, t"); tables.market_state = all("SELECT market, json_remove(state,'$.activeSlot','$.id','$.dex') state FROM market_state ORDER BY market"); }
  const api = createApi({ store, data, indexer, coreRules: data ? "rewrite-v1" : "portfolio-v1", corsOrigins: ["*"], ...({ now: () => now } as object) } as never);
  const srv = http.createServer(api); await new Promise<void>((r) => srv.listen(0, "127.0.0.1", () => r()));
  const port = (srv.address() as { port: number }).port;
  const get = async (p: string) => { const r = await fetch(`http://127.0.0.1:${port}${p}`); return { status: r.status, body: await r.json() }; };
  const traders = [...new Set((tables.trades as any[]).map((t) => t.trader))], markets = [...new Set((tables.trades as any[]).map((t) => t.slab_address))];
  const kinds = [...new Set((tables.events as any[]).map((e) => e.kind))], actors = [...new Set((tables.events as any[]).flatMap((e) => [e.actor, e.subject]).filter(Boolean))].slice(0, 25);
  const answers: Record<string, unknown> = {};
  const paths = ["/lean/trades", "/lean/trades?limit=3", "/lean/markets", "/lean/markets?limit=1", "/lean/markets?since=0", "/lean/events", "/lean/events?limit=5", "/nope", "/lean/candles?market=x&secs=7",
    ...traders.map((t) => `/lean/trades?trader=${t}`), ...markets.map((m) => `/lean/trades?market=${m}&limit=50`), ...kinds.map((k) => `/lean/events?kind=${k}&limit=1000`),
    ...actors.map((a) => `/lean/events?actor=${a}&limit=1000`), ...markets.map((m) => `/lean/events?market=${m}`)];
  if (data) paths.push("/lean/market-stats", ...(tables.markets as any[]).flatMap((m) => [60, 300, 3600, 86400].map((s) => `/lean/candles?market=${m.slab_address}&secs=${s}`)));
  for (const p of paths) answers[p] = await get(p);
  srv.close();
  return { label, tables, answers };
}

export async function replay(): Promise<{ label: string; tables: Record<string, unknown>; answers: Record<string, unknown> }[]> {
const result: unknown[] = [];
{ // 1. classic
  const dir = path.join(root, "tests/fixtures/lean/journey");
  const manifest = JSON.parse(fs.readFileSync(path.join(dir, "manifest.json"), "utf8"));
  const programs = programsFromJson(manifest.programs);
  const txs: any[] = fs.readFileSync(path.join(dir, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l)).filter((t) => !t.tx.meta.err);
  const store = new LocalLeanStore(":memory:"); const deps = store.deps();
  for (const t of txs) await recordLeanTransaction(leanTxFromParsed(t.signature, { ...t.tx, slot: t.slot, blockTime: t.blockTime }), programs, () => undefined, deps);
  result.push(await dump(store, null, { lastPass: 1, lastSlot: 1, passes: 1, lastErr: "", behind: false, socket: null, complete: () => true, requestsLastMinute: () => 0 }, "classic-journey", 1_700_000_000_000));
}
{ // 2. rewrite world
  const W = JSON.parse(fs.readFileSync(path.join(root, "tests/lean/fixtures/rewrite-world.json"), "utf8"));
  process.env.PROGRAM_ID ??= W.programs.core;
  const programs = programsFromJson({ core: W.programs.core, propAmm: W.programs.propAmm, insurance: W.programs.insurance, dex: W.dex, coreRules: "rewrite-v1" });
  const c = { n: 0 };
  const keys = (t: any): string[] => t.response.transaction.message.accountKeys.map((k: any) => k.pubkey ?? k);
  const rpc: RpcCall = async (method, params) => {
    const seen = W.txs.slice(0, c.n);
    if (method === "getSignaturesForAddress") { const [address, o] = params as [string, { limit: number; before?: string }]; let list = seen.filter((t: any) => keys(t).includes(address)).reverse(); if (o.before) list = list.slice(list.findIndex((t: any) => t.signature === o.before) + 1); return list.slice(0, o.limit).map((t: any) => ({ signature: t.signature, slot: t.response.slot, err: null })); }
    if (method === "getTransaction") return seen.find((t: any) => t.signature === params[0])?.response ?? null;
    if (method === "getMultipleAccounts") { const value = (params[0] as string[]).map((k) => { for (let i = seen.length - 1; i >= 0; i--) { const s = seen[i].states[k]; if (s) return s.post ? { data: [s.post, "base64"], owner: Buffer.from(s.post, "base64").length === 272 ? W.programs.propAmm : W.programs.core } : null; } return null; }); return { context: { slot: seen.at(-1)?.response.slot ?? 0 }, value }; }
    throw new Error(`unexpected ${method}`);
  };
  const time = () => W.txs[Math.max(0, c.n - 1)].response.blockTime * 1000 + 500;
  const store = new LocalLeanStore(":memory:");
  const data = new MarketData(store.db, {}, [], time);
  const indexer = new Indexer({ store, rpc, programs, sources: [W.dex, W.programs.insurance], pollMs: 30_000, market: { data, dex: W.dex }, now: time });
  for (c.n = 1; c.n <= W.txs.length; c.n++) { await indexer.pass(); await indexer.sample(); }
  c.n = W.txs.length;
  (data as unknown as { flush?: () => void }).flush?.();
  result.push(await dump(store, data, indexer, "rewrite-world", time()));
}
return result as never;
}
