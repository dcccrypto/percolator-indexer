// Runs every trades.price reader of percolator-launch feat/v22-app 983ac59a (app/lib/indexer-db.ts and
// app/lib/chart/trade-feed.ts, byte copies; only the ./supabase import gets a .ts extension) against the
// scratch PG seeded by scripts/seed.sql. Node >= 23 strips the TS types natively.
//   INDEXER_DATABASE_URL=postgres://postgres@127.0.0.1:55547/plx node run.mjs > ../logs/launch_readers.json
import * as db from "./indexer-db.ts";
import { createTradeFeed, pgTradeQuery, ZERO_UUID } from "./trade-feed.ts";
import postgres from "postgres";

const SLAB = "PLXLot6Market1111111111111111111111111111111";
const WALLET = "PLXTrader1111111111111111111111111111111111";
const LOT = { lotExp: 6, anchor: 0.000002 }; // what /api/candles passes: chain lot_exp + per-token mark
const out = {};
const rec = async (name, fn) => {
  try { out[name] = await fn(); } catch (e) { out[name] = { error: String(e?.message ?? e), code: e?.code }; }
};

const nowSec = Math.floor(Date.now() / 1000);
await rec("queryTrades", () => db.queryTrades(SLAB, 10));
await rec("queryTradesForCandles", () => db.queryTradesForCandles(SLAB, nowSec - 3600, nowSec + 60));
await rec("bucketCandles(queryTradesForCandles rows, 60s)", async () => db.bucketCandles(await db.queryTradesForCandles(SLAB, nowSec - 3600, nowSec + 60), 60));
const w = db.candleWindow(nowSec - 3600, nowSec, 60);
await rec("queryCandlesAggregated 60s lot{6,anchor 2e-6}", () => db.queryCandlesAggregated(SLAB, 60, w.firstBucket, w.endExclusive, { lot: LOT }));
await rec("queryCandlesAggregated 60s lot{6,anchor null}", () => db.queryCandlesAggregated(SLAB, 60, w.firstBucket, w.endExclusive, { lot: { lotExp: 6, anchor: null } }));
await rec("queryCandlesAggregated 60s lot undefined", () => db.queryCandlesAggregated(SLAB, 60, w.firstBucket, w.endExclusive, {}));
await rec("queryLastTradeSeed lot{6,anchor 2e-6}", () => db.queryLastTradeSeed(SLAB, nowSec + 60, LOT));
await rec("queryLastTradeSeed lot{6,anchor null}", () => db.queryLastTradeSeed(SLAB, nowSec + 60, { lotExp: 6, anchor: null }));
await rec("queryStatsAggregate", async () => { const r = await db.queryStatsAggregate(); return { ...r, volume24hRaw: String(r.volume24hRaw) }; });
for (const p of ["24h", "7d", "alltime"]) await rec(`queryLeaderboard ${p}`, () => db.queryLeaderboard(p, 10, []));
await rec("queryTraderStatsAggregate", () => db.queryTraderStatsAggregate(WALLET, []));
await rec("queryTraderStatsRows", () => db.queryTraderStatsRows(WALLET));
await rec("queryTraderTradesPage", () => db.queryTraderTradesPage(WALLET, 20, 0));
await rec("queryTraderTradesPage slab", () => db.queryTraderTradesPage(WALLET, 20, 0, SLAB));

// Live trade feed (price-WS trades:<slab>): the real pgTradeQuery + createTradeFeed, emits captured.
const sql = postgres(process.env.INDEXER_DATABASE_URL, { max: 1 });
const rows = await sql`SELECT created_at FROM trades WHERE slab_address = ${SLAB} ORDER BY created_at`;
const t0 = new Date(rows[0].created_at).getTime();
const emitted = [];
const feed = createTradeFeed({ query: pgTradeQuery(sql, "devnet"), watched: () => [SLAB], emit: (m) => emitted.push(m), now: () => t0 + 5_000 });
await rec("tradeFeed poll#1 (cursor = now-15s)", async () => ({ n: await feed.poll() }));
out["tradeFeed emitted"] = emitted.map(({ id, price, priceLotExp, size, side }) => ({ id, price, priceLotExp, size, side }));
void ZERO_UUID;
await sql.end();

console.log(JSON.stringify(out, (_k, v) => (typeof v === "bigint" ? String(v) : v), 2));
process.exit(0);
