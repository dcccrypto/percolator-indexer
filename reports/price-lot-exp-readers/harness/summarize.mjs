// summarize.mjs <logs dir> : one text block per mode from run100k-<mode>.json
import { readFileSync, existsSync } from "node:fs";
const dir = process.argv[2];
for (const m of ["oldest", "random"]) {
  const f = `${dir}/run100k-${m}.json`;
  if (!existsSync(f)) continue;
  const o = JSON.parse(readFileSync(f, "utf8"));
  console.log(`== mode ${m}`);
  console.log("naive SUM(|size|*price/1e6) by window x lot_exp:");
  for (const r of o.naiveNotionalByK) console.log(`  ${r.win.padEnd(7)} k${r.k} got ${r.got} truth ${r.truth} err% ${r.err_pct} null ${r.null_rows}/${r.rows}`);
  console.log(`queryStatsAggregate 24h err% ${o.queryStatsAggregate.errPct} (got ${o.queryStatsAggregate.got} truth ${o.queryStatsAggregate.truth})`);
  for (const p of ["24h", "7d", "alltime"]) {
    const l = o.queryLeaderboard[p];
    console.log(`queryLeaderboard ${p} err% ${l.errPct} perTrader ${JSON.stringify(l.perTraderErrPct)} top10 overlap ${l.top10Overlap}/10 no1 ${JSON.stringify(l.no1)}`);
  }
  const t = o.queryTraderStatsAggregate, fb = o.traderStatsFallbackPostgREST;
  console.log(`queryTraderStatsAggregate err% ${t.errPct} perTrader ${JSON.stringify(t.perTraderErrPct)} missingPrice ${t.tradesMissingPriceReported}`);
  console.log(`trader stats PostgREST fallback err% ${fb.errPct} perTrader ${JSON.stringify(fb.perTraderErrPct)} truncated ${fb.tradersTruncatedByMaxRows}/${fb.traders} (max ${fb.maxRowsPerTrader} rows/trader)`);
  console.log(`market trade list ${JSON.stringify(o.marketTradeList.byK)}`);
  console.log(`dashboard trade history rows ${o.dashboardTradeHistory.rows} wrong ${o.dashboardTradeHistory.wrong} ${JSON.stringify(o.dashboardTradeHistory.factors)}`);
  console.log(`candles ${JSON.stringify(o.candles.byK)}`);
  console.log(`indexer volume_24h_by_slab ${JSON.stringify(o.indexerVolume24hBySlab)}`);
}
