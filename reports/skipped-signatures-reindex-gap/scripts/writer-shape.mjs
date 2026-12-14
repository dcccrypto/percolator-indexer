// writer-shape.mjs <worktree> <prestUrl> <jwtFile>: replays the exact supabase-js call from
// src/lib/skippedSignatures.ts:95-100 (upsert, onConflict "signature,source", ignoreDuplicates true) against a
// scratch local PostgREST (service_role JWT), for the re-skip-after-reindex and restart-duplicate cases.
// Also logs the HTTP request PostgREST receives (method, query, Prefer) via a fetch wrapper.
import { createRequire } from "node:module";
import { readFileSync } from "node:fs";
const [wt, url, jwtFile] = process.argv.slice(2);
const req = createRequire(`${wt}/package.json`);
const { createClient } = req("@supabase/supabase-js");
const key = readFileSync(jwtFile, "utf8").trim();
const seen = [];
const fetchSpy = async (input, init) => {
  const u = new URL(typeof input === "string" ? input : input.url);
  const h = new Headers(init?.headers);
  if (init?.method === "POST") seen.push({ method: init.method, path: u.pathname + u.search, prefer: h.get("prefer") });
  // supabase-js targets <url>/rest/v1 (the Supabase gateway); a bare PostgREST serves at /.
  return fetch(u.toString().replace("/rest/v1/", "/"), init);
};
const sb = createClient(url, key, { auth: { persistSession: false }, global: { fetch: fetchSpy } });
const write = async (rows) => {
  const r = await sb.from("skipped_signatures").upsert(rows, { onConflict: "signature,source", ignoreDuplicates: true });
  return { status: r.status, error: r.error?.message ?? null };
};
const row = (signature, error) => ({ signature, source: "trade-indexer", slab: "SLAB1", network: "devnet", error });
const out = {};
out.d1 = await write([row("SIG_D", "D1: original")]);
out.d2_restart_dup = await write([row("SIG_D", "D2: after restart")]);
out.e1 = await write([row("SIG_E", "E1: original")]);
out.mark = await sb.from("skipped_signatures").update({ reindexed_at: "2026-12-14T10:00:00Z" }).eq("signature", "SIG_E");
out.mark = { status: out.mark.status, error: out.mark.error?.message ?? null };
out.e2_reskip = await write([row("SIG_E", "E2: re-index failed again")]);
const rows = await sb.from("skipped_signatures").select("signature,source,error,reindexed_at").in("signature", ["SIG_D", "SIG_E"]).order("signature");
out.rows = rows.data;
out.requests = seen;
console.log(JSON.stringify(out, null, 2));
