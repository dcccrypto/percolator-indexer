// capture.mjs: drive REAL postgrest-js 2.100.1 (lockfile version) -> REAL PostgREST 16.6 -> scratch PG16 with
// log_statement=all on, to capture the exact SQL for
//   W  = the writer call, a verbatim copy of src/lib/skippedSignatures.ts:95-100 (upsert, onConflict signature,source,
//        ignoreDuplicates true)
//   R* = candidate reindex-reader calls. No reader exists in the repo (0 readers of skipped_signatures in src at
//        4c17b26), so these are the minimal shapes a reindex job / alert would issue on the partial index.
// Scratch only. Prints request lines, never keys.
const PG = "/Users/khubair/agent-work/scratch-covp95-1124/node_modules/.pnpm/@supabase+postgrest-js@2.100.1/node_modules/@supabase/postgrest-js/dist/index.mjs";
const { PostgrestClient } = await import(PG);
import { readFileSync } from "node:fs";
const JWT = readFileSync("/tmp/sps/16/service_role.jwt", "utf8").trim();
const db = new PostgrestClient("http://127.0.0.1:59816", { headers: { Authorization: `Bearer ${JWT}`, apikey: JWT } });
const sig = (i) => ("CAPTURE" + i + "x".repeat(88)).slice(0, 88);
const rows = [0, 1, 2].map((i) => ({ signature: sig(i), source: "trade-indexer", slab: "SlabCap", network: "devnet", error: "getParsedTransactions returned null".slice(0, 500) }));
const out = {};
// W: verbatim writer builder chain
out.W = await db.from("skipped_signatures").upsert(rows, { onConflict: "signature,source", ignoreDuplicates: true });
out.W_dup = await db.from("skipped_signatures").upsert(rows, { onConflict: "signature,source", ignoreDuplicates: true });
// R1 oldest pending page
out.R1 = await db.from("skipped_signatures").select("*").is("reindexed_at", null).order("skipped_at", { ascending: true }).limit(100);
// R2 pending count for the alert (count=exact, head)
out.R2 = await db.from("skipped_signatures").select("*", { count: "exact", head: true }).is("reindexed_at", null);
// R3 oldest pending page for one source + network
out.R3 = await db.from("skipped_signatures").select("*").is("reindexed_at", null).eq("source", "trade-indexer").eq("network", "devnet").order("skipped_at", { ascending: true }).limit(100);
// R2b candidate query change: count over the indexed column only (lets the partial index serve an Index Only Scan)
out.R2b = await db.from("skipped_signatures").select("skipped_at", { count: "exact", head: true }).is("reindexed_at", null);
// R4 mark one reindexed
out.R4 = await db.from("skipped_signatures").update({ reindexed_at: new Date().toISOString() }).eq("signature", sig(0)).eq("source", "trade-indexer");
for (const [k, v] of Object.entries(out)) console.log(k, v.status, v.error ? v.error.message : "", Array.isArray(v.data) ? `rows=${v.data.length}` : "", v.count ?? "");
