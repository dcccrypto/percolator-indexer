// matrix.mjs <outdir> : sql-supa.txt + sql-plain.txt + http-supa.txt -> markdown role x object x verb matrix + flags.
import { readFileSync, existsSync } from "node:fs";
const O = process.argv[2];
const rd = (f) => (existsSync(`${O}/${f}`) ? readFileSync(`${O}/${f}`, "utf8").split("\n").filter((l) => l && !l.startsWith("psql:")) : []);
const sym = (res) => {
  if (!res) return "·";
  if (res.startsWith("ALLOWED")) return "**ALLOW** " + (res.match(/(rows|n)=(\S+)/)?.[2] ?? "");
  if (res.startsWith("DENIED")) return /row-level security/.test(res) ? "no (RLS)" : "no";
  const code = res.split(" ")[1];
  return { "55000": "no (55000 view not updatable)", "42809": "no (42809 not a table)", "0A000": "no (0A000 trigger fn)", PGRST202: "n/a (PGRST202 args required)", "23502": "grant ok (23502)", "25006": "n/a (25006 GET=read-only tx)" }[code] ?? `priv ok (${code})`;
};
const lines = [];
const p = (s = "") => lines.push(s);

function sqlTable(mode) {
  const rows = rd(`sql-${mode}.txt`).map((l) => l.split("|"));
  if (!rows.length) return;
  const objs = [...new Set(rows.map((r) => `${r[0]}|${r[1]}`))];
  p(`### Raw SQL (SET ROLE), DB rls_${mode}`);
  p();
  const verbs = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"];
  p(`| object | kind | ${["anon", "authenticated"].flatMap((r) => verbs.map((v) => `${r} ${v}`)).join(" | ")} | anon cols readable | any col write (anon/auth) |`);
  p(`|---|---|${"---|".repeat(12)}`);
  for (const o of objs) {
    const [k, name] = o.split("|");
    if (k === "f") continue;
    const get = (ro, v) => rows.find((r) => r[0] === k && r[1] === name && r[2] === "*" && r[3] === ro && r[4] === v)?.[5];
    const colsRead = rows.filter((r) => r[0] === k && r[1] === name && r[2] !== "*" && r[3] === "anon" && r[4] === "SELECT");
    const okCols = colsRead.filter((r) => r[5].startsWith("ALLOWED")).map((r) => r[2]);
    const colWrite = rows.filter((r) => r[0] === k && r[1] === name && r[2] !== "*" && r[4] !== "SELECT" && !r[5].startsWith("DENIED") && !/ 55000 /.test(r[5]));
    p(`| ${name} | ${k} | ${["anon", "authenticated"].flatMap((r) => verbs.map((v) => sym(get(r, v)))).join(" | ")} | ${okCols.length === colsRead.length ? `all ${okCols.length}` : okCols.length ? `${okCols.length}/${colsRead.length}: ${okCols.join(", ")}` : "none"} | ${colWrite.length ? "**" + colWrite.map((r) => `${r[3]} ${r[4]} ${r[2]}`).join("; ") + "**" : "none"} |`);
  }
  p();
  p(`| function | anon EXECUTE | authenticated EXECUTE |`);
  p(`|---|---|---|`);
  for (const o of objs.filter((x) => x.startsWith("f|"))) {
    const name = o.slice(2);
    const g = (ro) => sym(rows.find((r) => r[0] === "f" && r[1] === name && r[3] === ro)?.[5]);
    p(`| ${name} | ${g("anon")} | ${g("authenticated")} |`);
  }
  p();
}

function httpTable() {
  const rows = rd("http-supa.txt").map((l) => l.split("|"));
  if (!rows.length) return;
  const roles = ["none", "anon", "authenticated", "service_role"];
  p(`### Real PostgREST 16.6 over rls_supa (none = no Authorization header; service_role = control; every request rolled back)`);
  p();
  const verbs = ["SELECT", "INSERT", "UPDATE", "DELETE"];
  p(`| object | ${roles.flatMap((r) => verbs.map((v) => `${r} ${v}`)).join(" | ")} |`);
  p(`|---|${"---|".repeat(16)}`);
  const objs = [...new Set(rows.filter((r) => r[0] === "rel").map((r) => r[1]))];
  for (const o of objs) {
    const cell = (ro, v) => {
      if (v === "UPDATE") {
        const cs = rows.filter((r) => r[0] === "rel" && r[1] === o && r[3] === ro && r[4] === "UPDATE");
        const ok = cs.filter((r) => r[6].startsWith("ALLOWED"));
        if (ok.length) return `**ALLOW** ${ok.length}/${cs.length} cols`;
        return sym(cs[0]?.[6]) + (cs.some((r) => r[6] !== cs[0][6]) ? " (mixed)" : "");
      }
      const t = rows.find((r) => r[0] === "rel" && r[1] === o && r[2] === "*" && r[3] === ro && r[4] === v);
      let s = `${t?.[5] ?? ""} ${sym(t?.[6])}`;
      if (v === "SELECT" && !t?.[6].startsWith("ALLOWED")) {
        const cs = rows.filter((r) => r[0] === "rel" && r[1] === o && r[2] !== "*" && r[3] === ro && r[4] === "SELECT");
        const ok = cs.filter((r) => r[6].startsWith("ALLOWED")).map((r) => r[2]);
        if (ok.length) s += ` (cols ${ok.length}/${cs.length}: ${ok.join(", ")})`;
      }
      return s;
    };
    p(`| ${o} | ${roles.flatMap((r) => verbs.map((v) => cell(r, v))).join(" | ")} |`);
  }
  p();
  p(`| rpc | args | ${roles.flatMap((r) => [`${r} POST`, `${r} GET`]).join(" | ")} |`);
  p(`|---|---|${"---|".repeat(8)}`);
  for (const f of [...new Set(rows.filter((r) => r[0] === "rpc").map((r) => r[1]))]) {
    const g = (ro, v) => { const t = rows.find((r) => r[0] === "rpc" && r[1] === f && r[3] === ro && r[4] === v); return `${t?.[5]} ${sym(t?.[6])}`; };
    p(`| ${f} | ${rows.find((r) => r[1] === f)[2]} | ${roles.flatMap((r) => [g(r, "POST"), g(r, "GET")]).join(" | ")} |`);
  }
  p();
  for (const m of rows.filter((r) => r[0] === "meta")) p(`- ${m[1]} (${m[3]}): ${m[2]}`);
  p();
}

function flags() {
  p(`### Automatic flags`);
  const all = [...rd("sql-supa.txt").map((l) => ["sql-supa", ...l.split("|")]), ...rd("sql-plain.txt").map((l) => ["sql-plain", ...l.split("|")]),
    ...rd("http-supa.txt").map((l) => ["http", ...l.split("|")])];
  // a write counts when it ran OR when the privilege check passed and it failed later for a data reason
  // (NOT NULL etc.); 55000 non-updatable view, 42809 TRUNCATE on a view and 0A000 trigger fn are not reachable writes
  const wrote = (res) => res?.startsWith("ALLOWED") || (res?.startsWith("PASSED-PRIV") && !/^PASSED-PRIV (55000|42809|0A000|PGRST202|25006) /.test(res));
  const writes = all.filter((r) => r[0] !== "http" ? (r[5] !== "SELECT" && r[1] !== "f" && wrote(r[6])) : (r[1] === "rel" && r[4] !== "service_role" && r[5] !== "SELECT" && wrote(r[7])));
  const rpcs = all.filter((r) => (r[0] === "http" && r[1] === "rpc" && r[4] !== "service_role" && wrote(r[7])) || (r[0] !== "http" && r[1] === "f" && wrote(r[6])));
  p(`- anon/authenticated/no-header WRITE that passed the privilege check (ran, or failed only on data): ${writes.length}${writes.length ? "\n" + writes.map((r) => "  - " + r.join("|")).join("\n") : ""}`);
  p(`- anon/authenticated/no-header function call that passed the privilege check: ${rpcs.length}${rpcs.length ? "\n" + rpcs.map((r) => "  - " + r.join("|")).join("\n") : ""}`);
  // reads beyond what the launch app is meant to read with the anon key (markets, market_stats, oracle_markets,
  // markets_with_stats, and trades.{trader,size,created_at,size_provenance} per 20261119120000:16-20)
  const PUB = new Set(["markets", "market_stats", "oracle_markets", "markets_with_stats"]);
  const TRADES_OK = new Set(["trader", "size", "created_at", "size_provenance", "*"]);
  const reads = all.filter((r) => (r[0] !== "http" ? (r[1] !== "f" && r[5] === "SELECT" && /rows=[1-9]/.test(r[6] ?? "")) : (r[1] === "rel" && r[4] !== "service_role" && r[5] === "SELECT" && /n=[1-9]/.test(r[7] ?? "")))
    && !PUB.has(r[2]) && !(r[2] === "trades" && TRADES_OK.has(r[3])));
  p(`- client reads of rows outside the intended public set: ${reads.length}${reads.length ? "\n" + reads.map((r) => "  - " + r.join("|")).join("\n") : ""}`);
  const cat = existsSync(`${O}/catalog-supa.txt`) ? readFileSync(`${O}/catalog-supa.txt`, "utf8") : "";
  const sd = cat.split("### SECURITY DEFINER")[1]?.split("###")[0].split("\n").filter((l) => l.includes("|") && !/nspname|---/.test(l)) ?? [];
  p(`- SECURITY DEFINER functions outside pg_catalog/information_schema: ${sd.length}${sd.length ? " " + sd.join("; ") : ""}`);
  const views = cat.split("### relations")[1]?.split("###")[0].split("\n").filter((l) => /\|\s+[vm]\s+\|/.test(l)) ?? [];
  const noInv = views.filter((l) => !/security_invoker=(on|true)/.test(l));
  p(`- views: ${views.length}, without security_invoker: ${noInv.length}${noInv.length ? " " + noInv.map((l) => l.split("|")[0].trim()).join(", ") : ""}`);
}

p(`## Role x object x verb matrix (${existsSync(`${O}/setup.txt`) ? readFileSync(`${O}/setup.txt`, "utf8").split("\n").filter((l) => l.startsWith("[")).join("; ") : ""})`);
p();
sqlTable("supa");
sqlTable("plain");
httpTable();
flags();
console.log(lines.join("\n"));
