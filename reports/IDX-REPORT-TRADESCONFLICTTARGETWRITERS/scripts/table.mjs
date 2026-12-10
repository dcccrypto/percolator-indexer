// table.mjs <writers.json>: markdown per-writer x case table.
import { readFileSync } from "node:fs";
const j = JSON.parse(readFileSync(process.argv[2], "utf8"));
const short = (c) => c.replace(/"tx_signature":"[1-9A-HJ-NP-Za-km-z]{88}",?/g, "").slice(0, 90);
console.log(`PG ${j.pg}\n`);
console.log("| writer | site | conflict list | case | calls | expected | stored (asset/leg:price) | outcome |");
console.log("|---|---|---|---|---|---|---|---|");
for (const r of j.results)
  console.log(`| ${r.writer} | ${r.site} | ${r.onConflict ?? "none"} | ${r.kase} | ${r.calls.map(short).join(" ; ").replace(/\|/g, "/")} | ${r.expected} | ${r.stored} (${r.keys || "-"}) | **${r.outcome}**${r.note ? " — " + r.note : ""} |`);
