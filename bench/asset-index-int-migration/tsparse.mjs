// Parse the edge_json line (json_agg over the storedLegs.ts:66 select list, the same text PostgREST
// returns) the way supabase-js does (JSON.parse), then apply the reader comparisons from
// storedLegs.ts:157/174/196 (=== against a JS number) and tradeKey() from insertTradeRow.ts:243.
import { readFileSync } from "node:fs";
for (const f of process.argv.slice(2)) {
  const txt = readFileSync(f, "utf8");
  const a = txt.indexOf("edge_json|") + "edge_json|".length;
  const rows = JSON.parse(txt.slice(a, txt.indexOf("\nedge_json_types|", a)));
  const bad = rows.filter((r) => typeof r.asset_index !== "number" || !Number.isSafeInteger(r.asset_index));
  const eqOk = rows.filter((r) => r.asset_index === Number(r.tx_signature.slice(5))).length;
  const keys = rows.map((r) => `${r.tx_signature ?? ""}|${r.asset_index}|${r.leg_index}`);
  const keyOk = keys.filter((k, i) => k === `${rows[i].tx_signature}|${Number(rows[i].tx_signature.slice(5))}|0`).length;
  console.log(`${f}: rows=${rows.length} non-number=${bad.length} strictEq=${eqOk}/${rows.length} tradeKey=${keyOk}/${rows.length} values=${rows.map((r) => r.asset_index).join(",")}`);
}
