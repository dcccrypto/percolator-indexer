// Every trades.price reader of percolator-launch feat/v22-app 7e1fb411 (byte copies of app/lib/indexer-db.ts and
// app/lib/chart/trade-feed.ts; only `./supabase` -> `./supabase.ts`, a stub returning "devnet") against the mixed
// price_lot_exp fixture (seed.sql). Node >= 23 strips TS natively.
//   INDEXER_DATABASE_URL=postgres://postgres@127.0.0.1:55561/plx node run.mjs > ../logs/launch_<scen>.json  (external dir layout)
import * as db from "./indexer-db.ts";
import { createTradeFeed, pgTradeQuery } from "./trade-feed.ts";
import postgres from "postgres";

const M6 = "PLXMixLot6Mkt111111111111111111111111111111";
const A = "PLXTraderA111111111111111111111111111111111";
const B = "PLXTraderB111111111111111111111111111111111";
const K = 6;
// What /api/candles passes on a lot market: chain lot_exp + today's per-token mark (anchor). Fixture mark = last true price.
const ANCHOR = 0.0000032;
// components/trade/TradeHistory.tsx:189 -> lib/v22/lot-display.ts tokenUsdOfLotUsd(price, lotExp)
const tokenUsdOfLotUsd = (p, k) => (k === 0 ? p : p / 10 ** k);
const out = {};
const rec = async (name, fn) => {
  try { out[name] = await fn(); } catch (e) { out[name] = { error: String(e?.message ?? e), code: e?.code }; }
};
const nowSec = Math.floor(Date.now() / 1000);

await rec("queryTrades M6 (newest first) -> TradeHistory display", async () => {
  const r = await db.queryTrades(M6, 50);
  return r.map((x) => ({ id: x.id, raw: x.price, shown: tokenUsdOfLotUsd(Number(x.price), K) }));
});
for (const [n, w] of [["A", A], ["B", B]]) {
  await rec(`queryTraderTradesPage ${n} -> dashboard raw`, async () => {
    const r = await db.queryTraderTradesPage(w, 50, 0, M6);
    return { total: r.total, prices: (r.trades ?? r.rows ?? r).map?.((x) => x.price) ?? r };
  });
}
const w1h = db.candleWindow(nowSec - 26 * 3600, nowSec + 60, 3600);
for (const [n, lot] of [["anchor", { lotExp: K, anchor: ANCHOR }], ["anchorNull", { lotExp: K, anchor: null }], ["lotUnknown", undefined]]) {
  await rec(`queryCandlesAggregated 1h ${n}`, async () => {
    const r = await db.queryCandlesAggregated(M6, 3600, w1h.firstBucket, w1h.endExclusive, lot ? { lot } : {});
    const u = r.udf;
    return { nBars: u.t.length, firstClose: u.c[0], lastClose: u.c.at(-1), maxHigh: Math.max(...u.h), minLow: Math.min(...u.l), volSum: u.v.reduce((a, b) => a + Number(b), 0), anchorDependent: r.anchorDependent, closes: u.c };
  });
  await rec(`queryLastTradeSeed ${n}`, () => db.queryLastTradeSeed(M6, nowSec + 60, lot ?? {}));
}
await rec("queryStatsAggregate (all markets)", async () => { const r = await db.queryStatsAggregate(); return { ...r, volume24hRaw: String(r.volume24hRaw) }; });
for (const p of ["24h", "7d", "alltime"]) await rec(`queryLeaderboard ${p}`, () => db.queryLeaderboard(p, 10, []));
for (const [n, w] of [["A", A], ["B", B]]) await rec(`queryTraderStatsAggregate ${n}`, () => db.queryTraderStatsAggregate(w, []));

// Live trade feed: real pgTradeQuery + createTradeFeed, clock = newest M6 row + 5 s (feed starts at now - 15 s).
const sql = postgres(process.env.INDEXER_DATABASE_URL, { max: 1 });
const [last] = await sql`SELECT created_at FROM trades WHERE slab_address = ${M6} ORDER BY created_at DESC LIMIT 1`;
const emitted = [];
const feed = createTradeFeed({ query: pgTradeQuery(sql, "devnet"), watched: () => [M6], emit: (m) => emitted.push(m), now: () => new Date(last.created_at).getTime() + 5_000 });
await rec("tradeFeed poll", async () => ({ n: await feed.poll() }));
out["tradeFeed emitted"] = emitted.map(({ id, price, priceLotExp }) => ({ id, price, priceLotExp }));
await sql.end();
console.log(JSON.stringify(out, (_k, v) => (typeof v === "bigint" ? String(v) : v), 2));
process.exit(0);
