// Markdown rows from out/<label>.json for the report.
import { readFileSync, existsSync } from "node:fs";
const dir = new URL("./out/", import.meta.url).pathname;
const rows = [];
for (const l of ["r05x", "r1x", "r2x"]) {
  if (!existsSync(dir + l + ".json")) { rows.push(`| ${l} | (not finished) |`); continue; }
  const s = JSON.parse(readFileSync(dir + l + ".json", "utf8")).summary;
  const g = s.byMethod.getSignaturesForAddress ?? {}; const t = s.byMethod["getTransaction[batch]"] ?? {};
  const cg = s.callLatency.getSignaturesForAddress ?? {}; const ct = s.callLatency.getParsedTransactions ?? {};
  const ok = s.markets.reduce((a, m) => a + m.ok, 0), steps = s.markets.reduce((a, m) => a + m.steps, 0);
  rows.push(`| ${l} | ${s.minIntervalMs} ms (${s.targetRps.toFixed(1)}/s) | ${s.wallS} | ${s.http} / ${s.rpcCalls} | ${s.httpRps} | ${s.http429} + ${s.rpc429InBody} = ${s.pct429}% | ${s.otherErr} | gSFA ${g.p50 ?? "-"}/${g.p95 ?? "-"}; batch ${t.p50 ?? "-"}/${t.p95 ?? "-"} | gSFA ${cg.ok ?? 0}/${cg.n ?? 0} ${cg.p50 ?? "-"}/${cg.p95 ?? "-"}; gPTs ${ct.ok ?? 0}/${ct.n ?? 0} | ${s.txFetched} (${s.txPerS}/s) | ${s.limiterRateLimited} | ${ok}/${steps} | ${s.pace.callStartGapP50} |`);
}
console.log("| run | interval (target) | wall s | HTTP req / RPC calls | HTTP req/s | 429 (HTTP + in-body) | other err | wire p50/p95 ms (200 only) | logical calls ok/n, p50/p95 ms | tx fetched (tx/s) | limiter saw 429 | market steps ok/total | call-start gap p50 ms |");
console.log("|---|---|---|---|---|---|---|---|---|---|---|---|---|");
console.log(rows.join("\n"));
