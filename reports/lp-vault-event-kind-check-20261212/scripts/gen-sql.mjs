// rows.json -> probe.sql. Each batch is replayed the way PostgREST 12 sends an upsert:
//   INSERT INTO t(cols) SELECT cols FROM json_populate_recordset(NULL::t, $json) _ ON CONFLICT (...) DO NOTHING | DO UPDATE
// as service_role, one DO block per batch so a rejection is recorded (SQLSTATE + message) and the run carries on.
// Then every stored value is read back ::text and compared with what was sent.
//   node gen-sql.mjs <out/rows.json> <out/probe.sql>
import { readFileSync, writeFileSync } from "node:fs";
const [, , IN, OUTF] = process.argv;
const R = JSON.parse(readFileSync(IN, "utf8"));
const q = (s) => "'" + String(s).replace(/'/g, "''") + "'";
const dq = (s) => '"' + s + '"';
let sql = `\\set ON_ERROR_STOP on
DROP TABLE IF EXISTS public.probe_result, public.probe_sent;
CREATE TABLE public.probe_result(seq serial, grp text, label text, nrows int, ok bool, sqlstate text, msg text);
CREATE TABLE public.probe_sent(grp text, label text, tbl text, row jsonb);
GRANT ALL ON public.probe_result, public.probe_sent TO service_role; GRANT USAGE ON SEQUENCE probe_result_seq_seq TO service_role;
SET ROLE service_role;
`;
function upsert(grp, label, table, rows, onConflict, ignoreDuplicates) {
  if (!rows.length) { sql += `INSERT INTO probe_result(grp,label,nrows,ok,msg) VALUES (${q(grp)},${q(label)},0,NULL,'decoder emitted no event: nothing written');\n`; return; }
  const cols = Object.keys(rows[0]);
  for (const r of rows) for (const k of Object.keys(r)) if (!cols.includes(k)) cols.push(k);
  const cl = cols.map(dq).join(",");
  const json = JSON.stringify(rows);
  const conflict = ignoreDuplicates ? "DO NOTHING" : "DO UPDATE SET " + cols.map((c) => `${dq(c)} = EXCLUDED.${dq(c)}`).join(", ");
  sql += `DO $p$ BEGIN
  INSERT INTO public.${table}(${cl}) SELECT ${cl} FROM json_populate_recordset(NULL::public.${table}, ${q(json)}::json) _ ON CONFLICT (${onConflict}) ${conflict};
  INSERT INTO probe_result(grp,label,nrows,ok) VALUES (${q(grp)},${q(label)},${rows.length},true);
EXCEPTION WHEN others THEN
  INSERT INTO probe_result(grp,label,nrows,ok,sqlstate,msg) VALUES (${q(grp)},${q(label)},${rows.length},false,SQLSTATE,SQLERRM);
END $p$;
INSERT INTO probe_sent SELECT ${q(grp)}, ${q(label)}, ${q(table)}, x FROM jsonb_array_elements(${q(json)}::jsonb) x;
`;
}
for (const b of R.realBatches) upsert("real-events", b.sig, "lp_vault_events", b.rows, "signature,ix_index", b.opts.ignoreDuplicates);
// replay the real batches a second time: idempotency (DO NOTHING) must accept them again
for (const b of R.realBatches) upsert("real-events-replay", b.sig, "lp_vault_events", b.rows, "signature,ix_index", b.opts.ignoreDuplicates);
for (const b of R.synthBatches) upsert("synth-events", b.shape, "lp_vault_events", b.rows, "signature,ix_index", true);
upsert("real-positions", `all ${R.realPositions.length} real positions (one statement)`, "lp_vault_positions", R.realPositions, "network,registry,user_wallet", false);
for (const p of R.posSynth) upsert("synth-positions", p.shape, "lp_vault_positions", p.rows, "network,registry,user_wallet", false);
sql += `RESET ROLE;
\\pset format unaligned
\\pset fieldsep '\\t'
\\o ${OUTF.replace(/probe\.sql$/, "result.tsv")}
SELECT grp, label, nrows, ok, sqlstate, msg FROM probe_result ORDER BY seq;
\\o ${OUTF.replace(/probe\.sql$/, "roundtrip.tsv")}
-- every money/key value sent vs stored ::text (events)
SELECT s.label, s.row->>'signature' sig, s.row->>'ix_index' ix, k.key col, k.value #>> '{}' sent, (to_jsonb(e) ->> k.key) stored_json,
  CASE k.key WHEN 'collateral_atoms' THEN e.collateral_atoms::text WHEN 'lp_amount' THEN e.lp_amount::text WHEN 'domain' THEN e.domain::text WHEN 'kind' THEN e.kind ELSE NULL END stored_text
FROM probe_sent s JOIN lp_vault_events e ON e.signature = s.row->>'signature' AND e.ix_index = (s.row->>'ix_index')::int
CROSS JOIN LATERAL jsonb_each(s.row) k
WHERE s.tbl = 'lp_vault_events' AND s.grp <> 'real-events-replay' AND k.key IN ('collateral_atoms','lp_amount','domain','kind')
  AND (k.value #>> '{}') IS DISTINCT FROM CASE k.key WHEN 'collateral_atoms' THEN e.collateral_atoms::text WHEN 'lp_amount' THEN e.lp_amount::text WHEN 'domain' THEN e.domain::text WHEN 'kind' THEN e.kind END;
\\o ${OUTF.replace(/probe\.sql$/, "roundtrip-pos.tsv")}
SELECT s.label, k.key, k.value #>> '{}' sent, (to_jsonb(p) ->> k.key) stored
FROM probe_sent s JOIN lp_vault_positions p ON p.network = s.row->>'network' AND p.registry = s.row->>'registry' AND p.user_wallet = s.row->>'user_wallet'
CROSS JOIN LATERAL jsonb_each(s.row) k
WHERE s.tbl = 'lp_vault_positions' AND (k.key LIKE '%atoms' OR k.key IN ('lp_shares','pending_redeem_shares','onchain_lp_shares'))
  AND (k.value #>> '{}') IS DISTINCT FROM (to_jsonb(p) ->> k.key);
\\o ${OUTF.replace(/probe\.sql$/, "counts.tsv")}
SELECT kind, count(*), max(collateral_atoms)::text, max(lp_amount)::text, count(*) FILTER (WHERE lp_amount IS NULL) FROM lp_vault_events WHERE signature NOT LIKE 'synth%' GROUP BY kind ORDER BY kind;
\\o
`;
writeFileSync(OUTF, sql);
console.log(`batches: real ${R.realBatches.length}, synth ${R.synthBatches.length}, positions ${R.realPositions.length}+${R.posSynth.length}`);
