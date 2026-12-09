/**
 * Report-only harness (copied into tests/ for the run, removed after, never committed).
 * REAL recordSkippedSignatures (src/lib/skippedSignatures.ts) -> REAL postgrest-js -> REAL PostgREST 16.6 ->
 * scratch PG16 with ALL supabase/migrations replayed. Only @percolatorct/shared is stood in: getSupabase returns a
 * real PostgrestClient (service_role JWT); logger + captureException record into arrays.
 * (The real shared logger.js has no Sentry hook: only captureException reaches Sentry.)
 * Env: SSR_WT (worktree), SSR_OUT (json), SSR_FILE (JSONL path).
 */
import { describe, expect, it, vi, beforeEach, afterAll } from "vitest";
import { spawnSync } from "node:child_process";
import fs from "node:fs";

const OUT = process.env.SSR_OUT ?? "/tmp/ssr/writer.json";
const FILE = process.env.SSR_FILE ?? "/tmp/ssr/16/skipped.jsonl";
const PREST = "http://127.0.0.1:57816";

const cap = vi.hoisted(() => ({
  logs: [] as { level: string; msg: string; meta?: Record<string, unknown> }[],
  sentry: [] as { msg: string; extra: unknown }[],
  requests: [] as { method: string; url: string; prefer: string | null; status?: number; body?: string }[],
}));

vi.mock("@percolatorct/shared", async () => {
  const wt = process.env.SSR_WT!;
  const { PostgrestClient } = await import(`${wt}/node_modules/.pnpm/@supabase+postgrest-js@2.100.1/node_modules/@supabase/postgrest-js/dist/index.mjs`);
  const fsm = await import("node:fs");
  const JWT = fsm.readFileSync("/tmp/ssr/16/service_role.jwt", "utf8").trim();
  const countingFetch: typeof fetch = async (input, init) => {
    const h = new Headers(init?.headers);
    const r = { method: init?.method ?? "GET", url: String(input).replace("http://127.0.0.1:57816", ""), prefer: h.get("Prefer") } as (typeof cap.requests)[number];
    cap.requests.push(r);
    const res = await fetch(input, init);
    r.status = res.status;
    r.body = (await res.clone().text()).slice(0, 200);
    return res;
  };
  const db = new PostgrestClient("http://127.0.0.1:57816", { headers: { Authorization: `Bearer ${JWT}`, apikey: JWT }, fetch: countingFetch });
  const mk = (level: string) => (msg: string, meta?: Record<string, unknown>) => { cap.logs.push({ level, msg, meta }); };
  return {
    getSupabase: () => ({ from: (t: string) => db.from(t) }),
    createLogger: () => ({ warn: mk("warn"), error: mk("error"), info: mk("info"), debug: mk("debug") }),
    captureException: (e: Error, ctx: { extra?: unknown }) => { cap.sentry.push({ msg: e.message, extra: ctx?.extra }); },
  };
});

import { recordSkippedSignatures, resetSkippedSignatureDedupe, type SkippedSignature } from "../src/lib/skippedSignatures.js";

const psql = (q: string) => {
  const r = spawnSync("/opt/homebrew/opt/postgresql@18/bin/psql", ["-X", "-At", "-F", "|", "-h", "127.0.0.1", "-p", "57616", "-U", "postgres", "-d", "ssg", "-v", "ON_ERROR_STOP=1", "-c", q], { encoding: "utf8", env: { ...process.env, LC_ALL: "C" } });
  if (r.status !== 0) throw new Error(r.stderr);
  return r.stdout.trim();
};
const SIG = (tag: string) => (tag + "x".repeat(88)).slice(0, 88);
const snap = (s: string) => psql(`SELECT id || '|' || source || '|' || coalesce(slab,'') || '|' || coalesce(network,'') || '|' || error || '|' || skipped_at || '|' || coalesce(reindexed_at::text,'NULL') FROM skipped_signatures WHERE signature='${s}' ORDER BY id`);
const pgLogTail = () => { try { return fs.readFileSync("/tmp/ssr/16/pg.log", "utf8"); } catch { return ""; } };
const nonSkipLogs = () => cap.logs.filter((l) => !String(l.msg).startsWith("SKIPPED")).map((l) => ({ level: l.level, msg: l.msg, error: String(l.meta?.error ?? "").slice(0, 160), signatures: l.meta?.signatures }));
const results: Record<string, unknown>[] = [];
const rec = (o: Record<string, unknown>) => { const c = JSON.parse(JSON.stringify(o)); results.push(c); return c; };
const call = async (rows: SkippedSignature[]) => { try { await recordSkippedSignatures(rows); return "resolved"; } catch (e) { return "THREW " + (e as Error).message; } };
const row = (o: Partial<SkippedSignature> & { signature: string }): SkippedSignature => ({ source: "trade-indexer", slab: "SlabSsr", error: "getParsedTransactions returned null 3+ polls", ...o });
const reset = () => { cap.logs.length = 0; cap.requests.length = 0; cap.sentry.length = 0; resetSkippedSignatureDedupe(); delete process.env.SKIPPED_SIGNATURES_FILE; };

beforeEach(reset);
afterAll(() => { fs.writeFileSync(OUT, JSON.stringify(results, null, 1)); });

describe("skipped_signatures writer, real PostgREST + PG16", () => {
  it("D1 same (signature, source) twice in one process: second call is dropped in memory", async () => {
    const s = SIG("d1");
    const r1 = await call([row({ signature: s, error: "first" })]);
    const req1 = cap.requests.length, logs1 = cap.logs.length, sentry1 = cap.sentry.length;
    const r2 = await call([row({ signature: s, error: "second" })]);
    rec({ case: "D1 dup in-process", call1: r1, call2: r2, http_call1: cap.requests.slice(0, req1), http_call2: cap.requests.length - req1,
      error_logs_call1: logs1, error_logs_call2: cap.logs.length - logs1, sentry_call1: sentry1, sentry_call2: cap.sentry.length - sentry1, stored: snap(s) });
    expect(cap.requests.length - req1).toBe(0);
  });

  it("D2 same (signature, source) after a restart (dedupe set cleared): ON CONFLICT DO NOTHING, no error, first row kept", async () => {
    const s = SIG("d2");
    await call([row({ signature: s, error: "first" })]);
    const before = snap(s);
    const pgBefore = pgLogTail().length;
    await new Promise((r) => setTimeout(r, 30));
    reset();
    const r2 = await call([row({ signature: s, error: "second after restart" })]);
    const after = snap(s);
    const pgNew = pgLogTail().slice(pgBefore);
    rec({ case: "D2 dup after restart", call2: r2, http_call2: cap.requests, rows: Number(psql(`SELECT count(*) FROM skipped_signatures WHERE signature='${s}'`)),
      row_unchanged: before === after, before, after, refusals: nonSkipLogs(), sentry_call2: cap.sentry.length, pg_log_new_errors: pgNew.split("\n").filter((l) => /ERROR|duplicate/.test(l)) });
    expect(after).toBe(before);
  });

  it("D3 contrast: plain INSERT (no on_conflict) of the same pair through PostgREST = 409 / 23505", async () => {
    const s = SIG("d2");
    const jwt = fs.readFileSync("/tmp/ssr/16/service_role.jwt", "utf8").trim();
    const res = await fetch(`${PREST}/skipped_signatures`, { method: "POST", headers: { Authorization: `Bearer ${jwt}`, "Content-Type": "application/json" }, body: JSON.stringify({ signature: s, source: "trade-indexer" }) });
    rec({ case: "D3 plain insert contrast", status: res.status, body: (await res.text()).slice(0, 200) });
  });

  it("D4 batch: one new + one already stored in the same upsert", async () => {
    const old = SIG("d2"), fresh = SIG("d4new");
    const r = await call([row({ signature: old, error: "third" }), row({ signature: fresh })]);
    rec({ case: "D4 mixed batch", call: r, http: cap.requests.map((q) => ({ ...q, body: undefined })), old: snap(old), fresh: snap(fresh), refusals: nonSkipLogs() });
  });

  it("D5 re-skip after an operator marks reindexed_at: row stays NOT pending, new error text dropped", async () => {
    const s = SIG("d5");
    await call([row({ signature: s, error: "first skip" })]);
    psql(`UPDATE skipped_signatures SET reindexed_at = now() WHERE signature='${s}'`);
    reset();
    const r2 = await call([row({ signature: s, error: "skipped AGAIN" })]);
    rec({ case: "D5 re-skip after reindexed", call2: r2, stored: snap(s), pending: Number(psql(`SELECT count(*) FROM skipped_signatures WHERE reindexed_at IS NULL AND signature='${s}'`)), refusals: nonSkipLogs() });
  });

  it("M1 table absent, no SKIPPED_SIGNATURES_FILE: resolves, error log carries the signatures, Sentry event is the skip one", async () => {
    psql("ALTER TABLE skipped_signatures RENAME TO skipped_signatures_hidden; NOTIFY pgrst, 'reload schema'");
    await new Promise((r) => setTimeout(r, 1500));
    try {
      const s = SIG("m1");
      const r = await call([row({ signature: s }), row({ signature: SIG("m1b"), source: "lp-vault" })]);
      rec({ case: "M1 absent, no file", call: r, http: cap.requests, logs: cap.logs.map((l) => ({ level: l.level, msg: l.msg, error: String(l.meta?.error ?? "").slice(0, 160), signature: l.meta?.signature, signatures: l.meta?.signatures })), sentry: cap.sentry });

      reset();
      try { fs.unlinkSync(FILE); } catch { /* none */ }
      process.env.SKIPPED_SIGNATURES_FILE = FILE;
      const r2 = await call([row({ signature: SIG("m2") }), row({ signature: SIG("m2b"), source: "creator-lookup", slab: "" })]);
      const jsonl = fs.existsSync(FILE) ? fs.readFileSync(FILE, "utf8").trim().split("\n") : [];
      rec({ case: "M2 absent, file set", call: r2, logs: nonSkipLogs(), sentry: cap.sentry.length, jsonl });

      reset();
      process.env.SKIPPED_SIGNATURES_FILE = "/tmp/ssr/does-not-exist-dir/x.jsonl";
      const r3 = await call([row({ signature: SIG("m3") })]);
      rec({ case: "M3 absent, file unwritable at runtime", call: r3, logs: nonSkipLogs(), sentry: cap.sentry.length });

      reset();
      const r4 = await call([row({ signature: SIG("m1") })]);
      rec({ case: "M4 absent, restart re-skip of M1 sig (no file)", call: r4, http: cap.requests.length, logs: nonSkipLogs().length });
    } finally {
      psql("ALTER TABLE skipped_signatures_hidden RENAME TO skipped_signatures; NOTIFY pgrst, 'reload schema'");
      await new Promise((r) => setTimeout(r, 1500));
    }
    reset();
    const back = await call([row({ signature: SIG("m5") })]);
    rec({ case: "M5 table back, m1 sigs in DB?", call: back, m1_rows: Number(psql(`SELECT count(*) FROM skipped_signatures WHERE signature LIKE 'm1%' OR signature LIKE 'm2%' OR signature LIKE 'm3%'`)), m5_rows: Number(psql(`SELECT count(*) FROM skipped_signatures WHERE signature LIKE 'm5%'`)) });
  }, 30_000);
});
