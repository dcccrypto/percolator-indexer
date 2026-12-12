// usage: node analyze.mjs <census.jsonl> <vitest.json> <root>
import { readFileSync } from "node:fs";
const [, , jl, js, root] = process.argv;
const covered = {
  "tests/lpVault/decoder.test.ts": "#494",
  "tests/layout/registrationSlice.test.ts": "#506",
  "tests/services/TradeIndexer.lifecycle.test.ts": "#518",
  "tests/services/TradeIndexer.storedLegsPrefetch.killers.test.ts": "#518",
  "tests/services/TradeIndexer.batchHoldLotExp.killers.test.ts": "#518",
  "tests/lp-vault-cost-basis-207.test.ts": "#482",
};
const rows = readFileSync(jl, "utf8").trim().split("\n").map((l) => JSON.parse(l));
const dur = {};
try {
  const j = JSON.parse(readFileSync(js, "utf8"));
  for (const r of j.testResults) dur[r.name.replace(root + "/", "")] = (r.endTime - r.startTime);
} catch {}
const per = rows.map((r) => {
  const f = r.file.replace(root + "/", "");
  const calls = r.generate.calls + r.fromSeed.calls + r.fromSecretKey.calls;
  const ms = r.generate.ms + r.fromSeed.ms + r.fromSecretKey.ms;
  const first = r.generate.first || r.fromSeed.first || r.fromSecretKey.first || 0;
  return { f, calls, gen: r.generate.calls, seed: r.fromSeed.calls, sk: r.fromSecretKey.calls, ms, first, max: Math.max(r.generate.max, r.fromSeed.max, r.fromSecretKey.max), pr: covered[f] ?? "", fileMs: dur[f] ?? null };
}).filter((x) => x.calls > 0).sort((a, b) => b.ms - a.ms);
const tot = (xs, k) => xs.reduce((s, x) => s + x[k], 0);
console.log(`files reporting: ${rows.length}; files with keygen: ${per.length}; calls ${tot(per, "calls")}; ms ${tot(per, "ms").toFixed(0)}`);
console.log("rank | file | calls (gen/seed/sk) | keygen ms | first-call ms | max ms | file ms | open PR");
per.forEach((x, i) => console.log(`${i + 1} | ${x.f} | ${x.calls} (${x.gen}/${x.seed}/${x.sk}) | ${x.ms.toFixed(0)} | ${x.first.toFixed(0)} | ${x.max.toFixed(0)} | ${x.fileMs ?? "?"} | ${x.pr}`));
const rem = per.filter((x) => !x.pr), cov = per.filter((x) => x.pr);
console.log(`covered by open PRs: ${cov.length} files, ${tot(cov, "calls")} calls, ${tot(cov, "ms").toFixed(0)} ms`);
console.log(`remaining: ${rem.length} files, ${tot(rem, "calls")} calls, ${tot(rem, "ms").toFixed(0)} ms (sum of first-call ms ${tot(rem, "first").toFixed(0)})`);
