// httpprobe.mjs : every object PostgREST exposes x role x verb, through the REAL PostgREST 16.6 started by setup.sh
// (PGRST_DB_TX_END=rollback, so even allowed writes leave the seed untouched).
// Objects come from the service_role OpenAPI document (service_role sees every table/view/function).
// Roles: none (no Authorization header = the anon role), anon JWT, authenticated JWT, service_role JWT (control).
// Output lines: kind|object|column|role|verb|http|result
//   result = ALLOWED n=<rows>  |  DENIED <pg code>  |  PASSED-PRIV <pg code> <msg>  (privilege passed, failed later)
import { readFileSync } from "node:fs";
const D = process.env.RLP_D ?? "/tmp/idx-rlslive-20261210";
const U = `http://127.0.0.1:${process.env.RLP_PRPORT ?? 54641}`;
const tok = (r) => readFileSync(`${D}/${r}.jwt`, "utf8").trim();
const ROLES = ["none", "anon", "authenticated", "service_role"];

async function req(role, method, path, body, prefer = "return=minimal,count=exact") {
  const h = { "Content-Type": "application/json", Prefer: prefer };
  if (role !== "none") h.Authorization = `Bearer ${tok(role)}`;
  const r = await fetch(U + path, { method, headers: h, body: body === undefined ? undefined : JSON.stringify(body) });
  const text = await r.text();
  let j = null; try { j = JSON.parse(text); } catch {}
  const cr = r.headers.get("content-range");
  let n = cr && /\/(\d+|\*)$/.test(cr) ? cr.split("/")[1] : null;
  if ((n === null || n === "*") && Array.isArray(j)) n = String(j.length);
  if (r.ok) return { http: r.status, res: `ALLOWED n=${n ?? "?"}` };
  const code = j?.code ?? "?";
  if (code === "42501") return { http: r.status, res: `DENIED 42501` };
  return { http: r.status, res: `PASSED-PRIV ${code} ${String(j?.message ?? text).slice(0, 80).replace(/\|/g, "/")}` };
}

const api = await (await fetch(U + "/", { headers: { Authorization: `Bearer ${tok("service_role")}` } })).json();
const rels = [], fns = [];
for (const [p, ops] of Object.entries(api.paths)) {
  if (p === "/") continue;
  if (p.startsWith("/rpc/")) {
    const params = ops.post?.parameters?.find((x) => x.in === "body")?.schema?.properties ?? {};
    fns.push({ name: p.slice(5), args: Object.keys(params) });
  } else {
    const name = p.slice(1);
    rels.push({ name, cols: Object.keys(api.definitions?.[name]?.properties ?? {}) });
  }
}
const out = [];
const emit = (k, o, c, role, verb, r) => out.push([k, o, c, role, verb, r.http, r.res].join("|"));
for (const role of ROLES) {
  for (const { name, cols } of rels) {
    emit("rel", name, "*", role, "SELECT", await req(role, "GET", `/${name}?select=*`, undefined, "count=exact"));
    emit("rel", name, "*", role, "INSERT", await req(role, "POST", `/${name}`, {}));
    emit("rel", name, "*", role, "DELETE", await req(role, "DELETE", `/${name}`));
    for (const c of cols) {
      emit("rel", name, c, role, "SELECT", await req(role, "GET", `/${name}?select=${c}`, undefined, "count=exact"));
      emit("rel", name, c, role, "INSERT", await req(role, "POST", `/${name}`, { [c]: null }));
      emit("rel", name, c, role, "UPDATE", await req(role, "PATCH", `/${name}`, { [c]: null }));
    }
  }
  for (const { name, args } of fns) {
    const body = Object.fromEntries(args.map((a) => [a, null]));
    emit("rpc", name, args.join(",") || "-", role, "POST", await req(role, "POST", `/rpc/${name}`, body, "count=exact"));
    emit("rpc", name, args.join(",") || "-", role, "GET", await req(role, "GET", `/rpc/${name}`, undefined, "count=exact"));
  }
}
// what the anonymous OpenAPI root itself advertises
const anonApi = await (await fetch(U + "/")).json();
out.push(`meta|openapi-anon|${Object.keys(anonApi.paths ?? {}).filter((p) => p !== "/").sort().join(",")}|none|GET|200|-`);
out.push(`meta|openapi-service|${[...rels.map((r) => r.name), ...fns.map((f) => "rpc/" + f.name)].sort().join(",")}|service_role|GET|200|-`);
console.log(out.join("\n"));
