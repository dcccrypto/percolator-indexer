// run100k.mjs : every trades.price reader of percolator-launch feat/v22-app (byte copies of app/lib/indexer-db.ts,
// only ./supabase -> ./supabase.ts) plus the indexer's volume_24h_by_slab (over real PostgREST /rpc) and the
// trader-stats Supabase fallback select (over real PostgREST, reducer formula copied from
// app/app/api/trader/[wallet]/stats/route.ts:76-84), run against the seed100k.sql table and compared to ple_truth.
//   INDEXER_DATABASE_URL=postgres://postgres@127.0.0.1:55652/plx PR=http://127.0.0.1:54652 SVC_JWT_FILE=... node run100k.mjs <mode>
import * as db from "./indexer-db.ts";
import postgres from "postgres";
import { readFileSync } from "node:fs";

const mode = process.argv[2] ?? "?";
const sql = postgres(process.env.INDEXER_DATABASE_URL, { max: 2 });
const PR = process.env.PR;
const SVC = readFileSync(process.env.SVC_JWT_FILE, "utf8").trim();
const out = { mode };
const pct = (got, truth) => (truth === 0 ? (got === 0 ? 0 : Infinity) : +(((got - truth) / truth) * 100).toFixed(4));
const q = (a, p) => { const s = [...a].sort((x, y) => x - y); return s.length ? s[Math.min(s.length - 1, Math.floor(p * s.length))] : null; };
const mkts = await sql`SELECT slab, k, p_tok::float8 AS p_tok FROM ple_mkt ORDER BY slab`;
const kOf = Object.fromEntries(mkts.map((m) => [m.slab, m.k]));

// ---- truth
const TN = sql`(abs(size_q)::numeric / 1e6 * p_tok * power(10::numeric, k))`;
const [t24] = await sql`SELECT COALESCE(sum(${TN}),0)::float8 AS v FROM ple_truth WHERE ts >= now() - interval '24 hours'`;
const truthByTrader = async (w) => Object.fromEntries((await sql`
  SELECT trader, sum(${TN})::float8 AS v FROM ple_truth ${w === "24h" ? sql`WHERE ts >= now() - interval '24 hours'` : w === "7d" ? sql`WHERE ts >= now() - interval '7 days'` : sql``}
  GROUP BY trader`).map((r) => [r.trader, r.v]));
const mix = await sql`SELECT k, count(*)::int n, count(*) FILTER (WHERE legacy)::int legacy,
  sum(${TN})::float8 truth, sum(${TN}) FILTER (WHERE legacy)::float8 truth_legacy FROM ple_truth GROUP BY k ORDER BY k`;
out.seedMix = mix;
// The notional formula every launch volume reader uses (SUM |size| * price / 1e6), per lot_exp and per window.
out.naiveNotionalByK = await sql`
  SELECT w.win, p.k, round(sum(abs(t.size) * t.price / 1e6)::numeric, 2)::float8 AS got, round(sum(abs(p.size_q)::numeric / 1e6 * p.p_tok * power(10::numeric, p.k)), 2)::float8 AS truth,
         round(100 * (sum(abs(t.size) * t.price / 1e6) / sum(abs(p.size_q)::numeric / 1e6 * p.p_tok * power(10::numeric, p.k)) - 1), 4)::float8 AS err_pct,
         count(*) FILTER (WHERE t.price_lot_exp IS NULL)::int AS null_rows, count(*)::int AS rows
  FROM trades t JOIN ple_truth p USING (id)
  CROSS JOIN (VALUES ('24h', interval '24 hours'), ('7d', interval '7 days'), ('alltime', interval '100 years')) w(win, iv)
  WHERE t.created_at >= now() - w.iv
  GROUP BY w.win, p.k ORDER BY w.win, p.k`;

// ---- 1. queryStatsAggregate (/api/stats volume24h)
{
  const r = await db.queryStatsAggregate();
  const got = Number(r.volume24hRaw);
  out.queryStatsAggregate = { file: "app/lib/indexer-db.ts:576", got, truth: +t24.v.toFixed(2), errPct: pct(got, t24.v), trades24h: r.trades24h };
}

// ---- 2. queryLeaderboard (/api/leaderboard)
out.queryLeaderboard = {};
for (const p of ["24h", "7d", "alltime"]) {
  const rows = await db.queryLeaderboard(p, 1000, []);
  const tr = await truthByTrader(p);
  const got = rows.reduce((s, r) => s + r.totalVolume, 0);
  const truth = Object.values(tr).reduce((s, v) => s + v, 0);
  const per = rows.map((r) => pct(r.totalVolume, tr[r.trader]));
  const top10Got = rows.slice(0, 10).map((r) => r.trader);
  const top10Truth = Object.entries(tr).sort((a, b) => b[1] - a[1]).slice(0, 10).map((e) => e[0]);
  const rankTruth = Object.fromEntries(Object.entries(tr).sort((a, b) => b[1] - a[1]).map((e, i) => [e[0], i + 1]));
  out.queryLeaderboard[p] = {
    file: "app/lib/indexer-db.ts:651/667/683", traders: rows.length, got: +got.toFixed(2), truth: +truth.toFixed(2), errPct: pct(got, truth),
    perTraderErrPct: { min: q(per, 0), p50: q(per, 0.5), max: q(per, 0.999) },
    top10Overlap: top10Got.filter((t) => top10Truth.includes(t)).length,
    no1: { got: top10Got[0], truthRankOfGotNo1: rankTruth[top10Got[0]], truthNo1: top10Truth[0] },
  };
}

// ---- 3. queryTraderStatsAggregate (/api/trader/[wallet]/stats totalVolume, micro-USD)
{
  const tr = await truthByTrader("alltime");
  const per = []; let got = 0, truth = 0, missing = 0;
  for (const w of Object.keys(tr)) {
    const r = await db.queryTraderStatsAggregate(w, []);
    const g = Number(r.totalVolume) / 1e6; got += g; truth += tr[w]; missing += r.tradesMissingPrice;
    per.push(pct(g, tr[w]));
  }
  out.queryTraderStatsAggregate = { file: "app/lib/indexer-db.ts:805", traders: per.length, got: +got.toFixed(2), truth: +truth.toFixed(2), errPct: pct(got, truth),
    perTraderErrPct: { min: q(per, 0), p50: q(per, 0.5), max: q(per, 0.999) }, tradesMissingPriceReported: missing };
}

// ---- 4. trader stats Supabase fallback over real PostgREST (max-rows 1000), reducer from route.ts:76-84
{
  const tr = await truthByTrader("alltime");
  const toE6 = (n) => BigInt(Math.round(n * 1e6)); // route's toE6: round to micro-USD
  const per = []; let got = 0, truth = 0, capped = 0;
  const [cnt] = await sql`SELECT max(c)::int mx FROM (SELECT count(*) c FROM trades GROUP BY trader) x`;
  for (const w of Object.keys(tr).slice(0, 50)) {
    const res = await fetch(`${PR}/trades?select=side,size,price,fee,slab_address,created_at&trader=eq.${w}&network=eq.devnet&order=created_at.asc&limit=10000`, { headers: { Authorization: `Bearer ${SVC}` } });
    const rows = await res.json();
    const [{ n }] = await sql`SELECT count(*)::int n FROM trades WHERE trader = ${w}`;
    if (rows.length < n) capped++;
    let v = 0n;
    for (const r of rows) { const s = BigInt(String(r.size).split(".")[0]); v += ((s < 0n ? -s : s) * toE6(Number(r.price))) / 1_000_000n; }
    const g = Number(v) / 1e6; got += g; truth += tr[w]; per.push(pct(g, tr[w]));
  }
  out.traderStatsFallbackPostgREST = { file: "app/app/api/trader/[wallet]/stats/route.ts:79-84 (+ :169 select)", traders: per.length,
    got: +got.toFixed(2), truth: +truth.toFixed(2), errPct: pct(got, truth), perTraderErrPct: { min: q(per, 0), p50: q(per, 0.5), max: q(per, 0.999) },
    tradersTruncatedByMaxRows: capped, maxRowsPerTrader: cnt.mx };
}

// ---- 5. per-row price displays
{
  const res = { file: "app/lib/indexer-db.ts:112 -> components/trade/TradeHistory.tsx:189 tokenUsdOfLotUsd(price, k)", byK: {} };
  for (const m of mkts) {
    const rows = await db.queryTrades(m.slab, 500);
    const truth = Object.fromEntries((await sql`SELECT id::text, p_tok::float8 p FROM ple_truth WHERE slab = ${m.slab}`).map((r) => [r.id, r.p]));
    const ratios = rows.map((r) => (Number(r.price) / 10 ** m.k) / truth[r.id]);
    res.byK[`k${m.k} ${m.slab.slice(0, 6)}`] = { rows: rows.length, wrong: ratios.filter((x) => Math.abs(x - 1) > 1e-6).length,
      factors: [...new Set(ratios.filter((x) => Math.abs(x - 1) > 1e-6).map((x) => x.toExponential(0)))] };
  }
  out.marketTradeList = res;
}
{
  const res = { file: "app/lib/indexer-db.ts:923/935 -> components/dashboard/TradeHistory.tsx:270 (+CSV :111) raw price", rows: 0, wrong: 0, factors: {} };
  const traders = (await sql`SELECT DISTINCT trader FROM ple_truth ORDER BY trader LIMIT 40`).map((r) => r.trader);
  for (const w of traders) {
    const page = await db.queryTraderTradesPage(w, 100, 0);
    const ids = page.trades.map((t) => t.id);
    const truth = Object.fromEntries((await sql`SELECT id::text, p_tok::float8 p, k FROM ple_truth WHERE id = ANY(${ids}::uuid[])`).map((r) => [r.id, r]));
    for (const t of page.trades) {
      res.rows++;
      const x = Number(t.price) / truth[t.id].p;
      if (Math.abs(x - 1) > 1e-6) { res.wrong++; const key = `k${truth[t.id].k} x${x.toExponential(0)}`; res.factors[key] = (res.factors[key] ?? 0) + 1; }
    }
  }
  out.dashboardTradeHistory = res;
}

// ---- 6. candles (/api/candles/[slab]) 1h bars over 10 days, with and without anchor
{
  const res = { file: "app/lib/indexer-db.ts:280-303 candleAggSql (reads ple)" , byK: {} };
  const now = Math.floor(Date.now() / 1000);
  for (const m of mkts) {
    const w = db.candleWindow(now - 11 * 86400, now, 3600);
    const tb = await sql`SELECT (floor(extract(epoch FROM ts) / 3600) * 3600)::bigint AS t, max(p_tok)::float8 h, min(p_tok)::float8 l FROM ple_truth WHERE slab = ${m.slab} GROUP BY 1`;
    const T = Object.fromEntries(tb.map((r) => [String(r.t), r]));
    const one = async (anchor) => {
      const { udf } = await db.queryCandlesAggregated(m.slab, 3600, w.firstBucket, w.endExclusive, { lot: { lotExp: m.k, anchor } });
      let bad = 0, worst = 1;
      udf.t.forEach((t, i) => { const tr = T[String(t)]; const x = Math.max(udf.h[i] / tr.h, tr.l / udf.l[i]); if (x > 1.000001) bad++; worst = Math.max(worst, x); });
      return { bars: udf.t.length, badBars: bad, worstFactor: +worst.toPrecision(3) };
    };
    res.byK[`k${m.k} ${m.slab.slice(0, 6)}`] = { anchor: await one(m.p_tok), noAnchor: await one(null) };
  }
  out.candles = res;
}

// ---- 7. indexer volume_24h_by_slab over real PostgREST /rpc (size-only, lots)
{
  const r = await (await fetch(`${PR}/rpc/volume_24h_by_slab`, { method: "POST", headers: { Authorization: `Bearer ${SVC}`, "Content-Type": "application/json" }, body: JSON.stringify({ p_network: "devnet" }) })).json();
  const t = Object.fromEntries((await sql`SELECT slab, sum(abs(size_q))::text v, count(*)::int n FROM ple_truth WHERE ts >= now() - interval '24 hours' GROUP BY slab`).map((x) => [x.slab, x]));
  out.indexerVolume24hBySlab = { file: "supabase/migrations/20260726180000_volume_rollup_fn.sql:31-39", slabs: r.length,
    mismatches: r.filter((x) => String(x.volume_24h) !== t[x.slab_address].v || x.trade_count_24h !== t[x.slab_address].n).length };
}
await sql.end();
console.log(JSON.stringify(out, null, 1));
