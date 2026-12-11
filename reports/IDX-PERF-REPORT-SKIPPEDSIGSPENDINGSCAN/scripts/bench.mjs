// bench.mjs <size...> [--variant <name>] : for each size, load.sql, then 20x EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
// of each captured PostgREST statement (out/captured-sql.txt) as a PREPAREd statement under SET ROLE service_role
// (what PostgREST does: prepared statements on a pooled connection, role switched per request).
// Writes run inside BEGIN .. ROLLBACK so every iteration sees the same table.
// Scratch DB only (127.0.0.1:59616/sps). Output: out/bench-<variant>-<size>.json
import { spawnSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import { randomBytes } from "node:crypto";
const H = new URL(".", import.meta.url).pathname;
const OUT = H + "../out/";
const args = process.argv.slice(2);
const vi = args.indexOf("--variant");
const VARIANT = vi >= 0 ? args[vi + 1] : "base";
const NOLOAD = args.includes("--noload");
const sizes = args.filter((a, i) => /^\d+$/.test(a) && (vi < 0 || i !== vi + 1)).map(Number);
const ITER = 20;
const RS = "\u001e";
const psql = (sql, extra = []) => {
  const r = spawnSync("/opt/homebrew/opt/postgresql@18/bin/psql",
    ["-X", "-q", "-At", "-R", RS, "-h", "127.0.0.1", "-p", "59616", "-U", "postgres", "-d", "sps", "-v", "ON_ERROR_STOP=1", ...extra],
    { input: sql, encoding: "utf8", env: { ...process.env, LC_ALL: "C" }, maxBuffer: 1 << 28 });
  if (r.status !== 0) throw new Error(r.stderr);
  return r.stdout;
};
const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const newSig = () => Array.from(randomBytes(88), (b) => B58[b % 58]).join("");
const PG_TAIL = (body) => `SELECT '' AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, array[]::text[] AS header, ''::text AS body, nullif(current_setting('response.headers', true), '') AS response_headers, nullif(current_setting('response.status', true), '') AS response_status, '' AS response_inserted FROM (SELECT * FROM pgrst_source) _postgrest_t`;
const W_SQL = (tbl, conflict) => `WITH pgrst_source AS (INSERT INTO "public"."${tbl}"("error", "network", "signature", "slab", "source") SELECT "pgrst_body"."error", "pgrst_body"."network", "pgrst_body"."signature", "pgrst_body"."slab", "pgrst_body"."source" FROM (SELECT $1 AS json_data) pgrst_payload, LATERAL (SELECT "error", "network", "signature", "slab", "source" FROM json_to_recordset(pgrst_payload.json_data) AS _("error" text, "network" text, "signature" text, "slab" text, "source" text) ) pgrst_body ${conflict} RETURNING 1) ${PG_TAIL()}`;
const R_PAGE = (extraWhere) => `WITH pgrst_source AS ( SELECT "public"."skipped_signatures".* FROM "public"."skipped_signatures" WHERE  "public"."skipped_signatures"."reindexed_at" IS NULL ${extraWhere} ORDER BY "public"."skipped_signatures"."skipped_at" ASC  LIMIT $LIM OFFSET $OFF )  SELECT null::bigint AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, coalesce(json_agg(_postgrest_t), '[]') AS body, nullif(current_setting('response.headers', true), '') AS response_headers, nullif(current_setting('response.status', true), '') AS response_status, '' AS response_inserted FROM ( SELECT * FROM pgrst_source ) _postgrest_t`;
const Q = {
  R1_oldest100: { sql: R_PAGE("").replace("$LIM", "$1").replace("$OFF", "$2"), types: "bigint, bigint", params: () => "100, 0" },
  R5_exists_limit1: { sql: R_PAGE("").replace("$LIM", "$1").replace("$OFF", "$2"), types: "bigint, bigint", params: () => "1, 0" },
  R2_count_pending: { sql: `WITH pgrst_source AS ( SELECT "public"."skipped_signatures".* FROM "public"."skipped_signatures" WHERE  "public"."skipped_signatures"."reindexed_at" IS NULL    )  SELECT pg_catalog.count(_postgrest_t) AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, ''::text AS body, nullif(current_setting('response.headers', true), '') AS response_headers, nullif(current_setting('response.status', true), '') AS response_status, '' AS response_inserted FROM ( SELECT * FROM pgrst_source ) _postgrest_t`, types: "", params: () => null },
  R2b_count_skipped_at_only: { sql: `WITH pgrst_source AS ( SELECT "public"."skipped_signatures"."skipped_at" FROM "public"."skipped_signatures" WHERE  "public"."skipped_signatures"."reindexed_at" IS NULL    )  SELECT pg_catalog.count(_postgrest_t) AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, ''::text AS body, nullif(current_setting('response.headers', true), '') AS response_headers, nullif(current_setting('response.status', true), '') AS response_status, '' AS response_inserted FROM ( SELECT * FROM pgrst_source ) _postgrest_t`, types: "", params: () => null },
  R3_src_net_100: { sql: R_PAGE(`AND  "public"."skipped_signatures"."source" = $1 AND  "public"."skipped_signatures"."network" = $2 `).replace("$LIM", "$3").replace("$OFF", "$4"), types: "text, text, bigint, bigint", params: () => "'trade-indexer', 'devnet', 100, 0" },
  R3b_rare_src_100: { sql: R_PAGE(`AND  "public"."skipped_signatures"."source" = $1 AND  "public"."skipped_signatures"."network" = $2 `).replace("$LIM", "$3").replace("$OFF", "$4"), types: "text, text, bigint, bigint", params: () => "'creator-lookup', 'devnet', 100, 0" },
  R4_mark_reindexed: { sql: `WITH pgrst_source AS (UPDATE "public"."skipped_signatures" SET "reindexed_at" = "pgrst_body"."reindexed_at" FROM (SELECT $1 AS json_data) pgrst_payload, LATERAL (SELECT "reindexed_at" FROM json_to_record(pgrst_payload.json_data) AS _("reindexed_at" timestamp with time zone) ) pgrst_body  WHERE  "public"."skipped_signatures"."signature" = $2 AND  "public"."skipped_signatures"."source" = $3 RETURNING 1) ${PG_TAIL()}`, types: "json, text, text", write: true, params: (ctx, i) => { const [s, src] = ctx.pending[i % ctx.pending.length]; return `$j$${JSON.stringify({ reindexed_at: new Date().toISOString() })}$j$, '${s}', '${src}'`; } },
  W1_new: { sql: W_SQL("skipped_signatures", `ON CONFLICT("signature", "source") DO NOTHING`), types: "json", write: true, params: () => `$j$${JSON.stringify(mkRows(1))}$j$` },
  W10_new: { sql: W_SQL("skipped_signatures", `ON CONFLICT("signature", "source") DO NOTHING`), types: "json", write: true, params: () => `$j$${JSON.stringify(mkRows(10))}$j$` },
  W10_dup: { sql: W_SQL("skipped_signatures", `ON CONFLICT("signature", "source") DO NOTHING`), types: "json", write: true, params: (ctx, i) => `$j$${JSON.stringify(ctx.existing.slice((i * 10) % ctx.existing.length, (i * 10) % ctx.existing.length + 10).map(([s, src]) => ({ signature: s, source: src, slab: "SlabDup", network: "devnet", error: "re-skip" })))}$j$` },
  W10_new_noUQ_ctl: { sql: W_SQL("ss_nouq", ""), types: "json", write: true, ctl: true, params: () => `$j$${JSON.stringify(mkRows(10))}$j$` },
};
function mkRows(k) { return Array.from({ length: k }, () => ({ signature: newSig(), source: "trade-indexer", slab: "SlabBench", network: "devnet", error: "getParsedTransactions returned null 3+ polls" })); }
const walk = (n, acc) => { acc.push({ t: n["Node Type"], idx: n["Index Name"], rel: n["Relation Name"], sortKey: n["Sort Key"], rows: n["Actual Rows"], loops: n["Actual Loops"], filterRemoved: n["Rows Removed by Filter"] }); (n.Plans || []).forEach((c) => walk(c, acc)); return acc; };
const pct = (a, p) => { const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)]; };
const qsel = process.env.ONLY ? process.env.ONLY.split(",") : Object.keys(Q);
for (const n of sizes) {
  const t0 = Date.now();
  if (!NOLOAD) psql("", ["-v", `n=${n}`, "-f", H + "load.sql"]);
  const loadMs = Date.now() - t0;
  // control table: same rows, PK + partial index, NO unique(signature,source)
  if (qsel.includes("W10_new_noUQ_ctl")) psql(`DROP TABLE IF EXISTS ss_nouq; CREATE TABLE ss_nouq (LIKE skipped_signatures INCLUDING DEFAULTS); ALTER TABLE ss_nouq ADD PRIMARY KEY (id); INSERT INTO ss_nouq SELECT * FROM skipped_signatures; CREATE INDEX ON ss_nouq (skipped_at) WHERE reindexed_at IS NULL; VACUUM (ANALYZE) ss_nouq; GRANT ALL ON ss_nouq TO service_role;`);
  const stats = psql(`SELECT count(*), count(*) FILTER (WHERE reindexed_at IS NULL), pg_relation_size('skipped_signatures'), pg_relation_size('skipped_signatures_pkey'), pg_relation_size('skipped_signatures_signature_source_key'), pg_relation_size('skipped_signatures_pending') FROM skipped_signatures`).split(RS)[0].split("|").map(Number);
  const indexes = psql(`SELECT indexdef FROM pg_indexes WHERE tablename='skipped_signatures' ORDER BY 1`).split(RS).filter(Boolean);
  const pending = psql(`SELECT signature || '|' || source FROM skipped_signatures WHERE reindexed_at IS NULL ORDER BY random() LIMIT 40`).split(RS).filter(Boolean).map((l) => l.split("|"));
  const existing = psql(`SELECT signature || '|' || source FROM skipped_signatures ORDER BY random() LIMIT 400`).split(RS).filter(Boolean).map((l) => l.split("|"));
  const ctx = { pending, existing };
  const res = { variant: VARIANT, size: n, loadMs, rows: stats[0], pending: stats[1], bytes: { heap: stats[2], pkey: stats[3], uq_sig_src: stats[4], pending_idx: stats[5] }, indexes, queries: {} };
  for (const name of qsel) {
    const q = Q[name];
    let sql = `SET ROLE service_role;\nPREPARE p${q.types ? `(${q.types})` : ""} AS ${q.sql};\n`;
    for (let i = 0; i < ITER; i++) {
      const p = q.params(ctx, i);
      const ex = `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE p${p ? `(${p})` : ""};`;
      sql += q.write ? `BEGIN;\n${ex}\nROLLBACK;\n` : ex + "\n";
    }
    const plans = psql(sql).split(/[\n\u001e](?=\[\n)/).map((s) => s.trim()).filter((s) => s.startsWith("[")).map((s) => JSON.parse(s)[0]);
    if (plans.length !== ITER) throw new Error(`${name}: got ${plans.length} plans`);
    const exec = plans.map((p) => p["Execution Time"]);
    const plan = plans.map((p) => p["Planning Time"]);
    const nodes = walk(plans[ITER - 1].Plan, []);
    const nodes0 = walk(plans[0].Plan, []);
    const top = plans[ITER - 1].Plan;
    res.queries[name] = {
      exec_ms: exec, plan_ms: plan,
      p50_exec: pct(exec, 50), p95_exec: pct(exec, 95), p50_plan: pct(plan, 50), p95_plan: pct(plan, 95),
      p50_total: pct(exec.map((e, i) => e + plan[i]), 50), p95_total: pct(exec.map((e, i) => e + plan[i]), 95),
      buffers_last: { hit: top["Shared Hit Blocks"], read: top["Shared Read Blocks"], dirtied: top["Shared Dirtied Blocks"], written: top["Shared Written Blocks"] },
      nodes_first: nodes0.map((x) => [x.t, x.idx ?? x.rel ?? "", x.sortKey ? "sort:" + x.sortKey.join(",") : ""].filter(Boolean).join(" ")),
      nodes_last: nodes.map((x) => [x.t, x.idx ?? x.rel ?? "", x.sortKey ? "sort:" + x.sortKey.join(",") : ""].filter(Boolean).join(" ")),
      seqscan: nodes.some((x) => x.t === "Seq Scan" && x.rel === "skipped_signatures") || nodes0.some((x) => x.t === "Seq Scan" && x.rel === "skipped_signatures"),
      sort: nodes.some((x) => x.t === "Sort" || x.t === "Incremental Sort"),
      uses_pending_idx: nodes.some((x) => x.idx === "skipped_signatures_pending"),
      filter_removed_last: nodes.reduce((a, x) => a + (x.filterRemoved ?? 0) * (x.loops ?? 1), 0),
      plan_text_last_json: plans[ITER - 1].Plan,
    };
    console.log(`${VARIANT} n=${n} ${name.padEnd(18)} p50 ${res.queries[name].p50_exec.toFixed(3)} p95 ${res.queries[name].p95_exec.toFixed(3)} ms exec | plan p50 ${res.queries[name].p50_plan.toFixed(3)} | ${res.queries[name].nodes_last.join(" > ")} | hit ${top["Shared Hit Blocks"]} read ${top["Shared Read Blocks"]}`);
  }
  writeFileSync(`${OUT}bench-${VARIANT}-${n}.json`, JSON.stringify(res, null, 1));
  console.log(`${VARIANT} n=${n} rows=${res.rows} pending=${res.pending} load ${loadMs} ms bytes ${JSON.stringify(res.bytes)}`);
}
