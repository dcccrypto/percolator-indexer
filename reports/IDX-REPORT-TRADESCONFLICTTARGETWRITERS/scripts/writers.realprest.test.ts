/**
 * Report-only harness (copied into tests/ for the run by run_all.sh, never committed to src).
 * Every trades writer on feat/v22-indexer, REAL src/db/insertTradeRow.ts -> REAL postgrest-js 2.100.1 -> REAL local
 * PostgREST 16.6 -> scratch PG16 built from ALL supabase/migrations. getSupabase() is the only stand-in.
 * Per writer x case we record the call result, the rows stored, and classify:
 *   accepted        - call ok, stored == expected logical rows, return value right
 *   42P10           - no unique index matches the conflict list (nothing stored)
 *   refused-loud    - call threw / returned an error, nothing stored (caller sees it)
 *   SILENT-DUP      - call ok but more rows stored than logical trades
 *   SILENT-DROP     - call ok but a logically new trade is not stored, or reported as "duplicate"
 * Env: TCTW_PGPORT, TCTW_PRPORT, TCTW_D, TCTW_DB, TCTW_OUT.
 */
import { describe, expect, it, vi } from "vitest";
import { spawnSync } from "node:child_process";
import fs from "node:fs";

const PG = process.env.TCTW_PGPORT ?? "55716";
const DBN = process.env.TCTW_DB ?? "tctw";
const OUT = process.env.TCTW_OUT ?? "/tmp/tctw/writers.json";

const h = vi.hoisted(() => ({ db: null as any }));
vi.mock("@percolatorct/shared", async () => {
  const path = await import("node:path");
  const { PostgrestClient } = await import(
    path.resolve("node_modules/.pnpm/@supabase+postgrest-js@2.100.1/node_modules/@supabase/postgrest-js/dist/index.mjs")
  );
  const fsm = await import("node:fs");
  const d = process.env.TCTW_D ?? "/tmp/tctw";
  const JWT = fsm.readFileSync(`${d}/service.jwt`, "utf8").trim();
  h.db = new PostgrestClient(`http://127.0.0.1:${process.env.TCTW_PRPORT ?? "54916"}`, {
    headers: { Authorization: `Bearer ${JWT}`, apikey: JWT },
  });
  return {
    getSupabase: () => ({ from: (t: string) => h.db.from(t) }),
    getNetwork: () => "devnet",
    createLogger: () => ({ warn: () => {}, error: () => {}, info: () => {}, debug: () => {} }),
  };
});

import { insertTradeRow, insertTradeRows, resetProvenanceColumnProbe, type IndexerTradeRow } from "../src/db/insertTradeRow.js";

const psql = (q: string) => {
  const r = spawnSync("/opt/homebrew/opt/postgresql@16/bin/psql",
    ["-X", "-At", "-h", "127.0.0.1", "-p", PG, "-U", "postgres", "-d", DBN, "-v", "ON_ERROR_STOP=1", "-c", q],
    { encoding: "utf8", env: { ...process.env, LC_ALL: "C" }, maxBuffer: 1 << 24 });
  if (r.status !== 0) throw new Error(r.stderr || "psql failed");
  return r.stdout.trim();
};
const SLAB = "SlabTctw16";
psql(`INSERT INTO markets (slab_address, mint_address, deployer) VALUES ('${SLAB}', 'MintTctw', 'DeployerTctw') ON CONFLICT DO NOTHING`);
const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
let sigN = 0;
/** A fresh 88-char base58 signature per call. */
const newSig = () => { sigN++; let s = ""; let x = sigN * 7919 + 12345; for (let i = 0; i < 88; i++) { s += B58[(x + i * 31) % 58]; x = (x * 1103515245 + 12345) % 2147483647; } return s; };
const row = (sig: string, o: Partial<IndexerTradeRow> = {}): IndexerTradeRow => ({
  slab_address: SLAB, trader: "tctwT", side: "long", size: "10", price: 1.5, fee: 0.01,
  tx_signature: sig, asset_index: 0, leg_index: 0, size_provenance: "matcher_exact", ...o,
});
const stored = (sig: string) => Number(psql(`SELECT count(*) FROM trades WHERE tx_signature = '${sig}'`));
const storedKeys = (sig: string) => psql(`SELECT string_agg(asset_index||'/'||leg_index||':'||coalesce(price::text,'null'), ' ' ORDER BY asset_index, leg_index) FROM trades WHERE tx_signature = '${sig}'`);

type Res = { writer: string; site: string; onConflict: string | null; kase: string; calls: string[]; expected: number; stored: number; keys: string; outcome: string; note?: string };
const results: Res[] = [];
const attempt = async (f: () => Promise<any>) => {
  try { const v = await f(); return "ok " + JSON.stringify(v); } catch (e) { return "throw " + (e as Error).message.replace(/\s+/g, " ").slice(0, 140); }
};
/**
 * Classify. `newFlags[i]` = whether call i is expected to report "new" (W1: its key in the returned list,
 * W2: true). A call that wrote a logically new row but reported it as duplicate is SILENT-DROP of its side effects.
 */
function classify(calls: string[], expected: number, got: number, reportOk: boolean): string {
  const threw = calls.some((c) => c.startsWith("throw"));
  if (calls.some((c) => /42P10/.test(c))) return "42P10";
  if (got > expected) return "SILENT-DUP";
  if (got < expected) return threw ? "refused-loud (lost if caller drops)" : "SILENT-DROP";
  if (threw) return expected === 0 ? "refused-loud" : "accepted (+loud error)";
  return reportOk ? "accepted" : "SILENT-DROP (return value)";
}
async function runCase(writer: string, site: string, onConflict: string | null, kase: string, sig: string,
  fs_: (() => Promise<any>)[], expected: number, check: (calls: string[]) => boolean, note?: string) {
  const calls: string[] = [];
  for (const f of fs_) calls.push(await attempt(f));
  const got = stored(sig);
  const r: Res = { writer, site, onConflict, kase, calls, expected, stored: got, keys: storedKeys(sig), outcome: classify(calls, expected, got, check(calls)), note };
  results.push(r);
  return r;
}

const W1 = "insertTradeRows";
const W1S = "src/db/insertTradeRow.ts:212-219 (.upsert ignoreDuplicates + select)";
const W1C = "tx_signature,asset_index,leg_index";
const W2 = "insertTradeRow";
const W2S = "src/db/insertTradeRow.ts:57,59 (.insert, 23505 swallowed at :61)";
const W3 = "backfill-price-zero-trades update";
const W3S = "src/scripts/backfill-price-zero-trades.ts:321-327 (.update by id)";
const k = (sig: string, a: number, l: number) => `{"tx_signature":"${sig}","asset_index":${a},"leg_index":${l}}`;

describe("trades writers x cases via real PostgREST 16.6 on PG16 (all migrations)", () => {
  // ---------- W1 insertTradeRows ----------
  it("W1 C1 new row", async () => {
    const s = newSig();
    const r = await runCase(W1, W1S, W1C, "C1 new row", s, [() => insertTradeRows([row(s)])], 1, (c) => c[0] === `ok [${k(s, 0, 0)}]`);
    expect(r.outcome).toBe("accepted");
  });
  it("W1 C2 exact duplicate (2nd call same row)", async () => {
    const s = newSig();
    const r = await runCase(W1, W1S, W1C, "C2 exact duplicate", s, [() => insertTradeRows([row(s)]), () => insertTradeRows([row(s)])], 1, (c) => c[1] === "ok []");
    expect(r.outcome).toBe("accepted");
  });
  it("W1 C2b same key, different payload (price 1.5 then 9)", async () => {
    const s = newSig();
    const r = await runCase(W1, W1S, W1C, "C2b same key diff payload", s, [() => insertTradeRows([row(s)]), () => insertTradeRows([row(s, { price: 9 })])], 1, (c) => c[1] === "ok []", "first write kept");
    expect(r.keys).toBe("0/0:1.5");
  });
  it("W1 C2c duplicate inside one batch", async () => {
    const s = newSig();
    const r = await runCase(W1, W1S, W1C, "C2c dup inside one batch", s, [() => insertTradeRows([row(s), row(s)])], 1, (c) => c[0] === `ok [${k(s, 0, 0)}]`);
    expect(r.outcome).toBe("accepted");
  });
  it("W1 C3 same signature, different leg (separate calls)", async () => {
    const s = newSig();
    const r = await runCase(W1, W1S, W1C, "C3 same sig diff leg", s, [() => insertTradeRows([row(s)]), () => insertTradeRows([row(s, { leg_index: 1 })])], 2, (c) => c[1] === `ok [${k(s, 0, 1)}]`);
    expect(r.outcome).toBe("accepted");
  });
  it("W1 C3b same signature, different asset", async () => {
    const s = newSig();
    const r = await runCase(W1, W1S, W1C, "C3b same sig diff asset", s, [() => insertTradeRows([row(s)]), () => insertTradeRows([row(s, { asset_index: 1 })])], 2, (c) => c[1] === `ok [${k(s, 1, 0)}]`);
    expect(r.outcome).toBe("accepted");
  });
  it("W1 C3c batch: known leg + new leg", async () => {
    const s = newSig();
    const r = await runCase(W1, W1S, W1C, "C3c batch known+new leg", s, [() => insertTradeRows([row(s)]), () => insertTradeRows([row(s), row(s, { leg_index: 1 })])], 2, (c) => c[1] === `ok [${k(s, 0, 1)}]`);
    expect(r.outcome).toBe("accepted");
  });
  it("W1 C4 NULL leg_index", async () => {
    const s = newSig();
    const r = await runCase(W1, W1S, W1C, "C4 NULL leg_index", s, [() => insertTradeRows([row(s, { leg_index: null as any })])], 0, () => true);
    expect(r.stored).toBe(0);
  });
  it("W1 C4b NULL asset_index", async () => {
    const s = newSig();
    const r = await runCase(W1, W1S, W1C, "C4b NULL asset_index", s, [() => insertTradeRows([row(s, { asset_index: null as any })])], 0, () => true);
    expect(r.stored).toBe(0);
  });
  it("W1 C4c leg_index omitted (undefined) in a 2-row batch", async () => {
    const s = newSig();
    const bad = row(s, { leg_index: 1 }); delete (bad as any).leg_index;
    const r = await runCase(W1, W1S, W1C, "C4c undefined leg_index in batch", s, [() => insertTradeRows([row(s), bad])], 0, () => true, "whole batch: valid leg 0 rides with it");
    expect(r.stored).toBeLessThanOrEqual(2);
  });
  it("W1 C4d NULL leg row poisons a batch with a valid new row", async () => {
    const s = newSig();
    const r = await runCase(W1, W1S, W1C, "C4d NULL leg + valid row, one batch", s, [() => insertTradeRows([row(s), row(s, { leg_index: null as any })])], 1, () => true, "expected=1 valid row");
    expect(r.stored).toBeLessThanOrEqual(1);
  });
  it("W1 C4e NULL signature", async () => {
    const s = newSig();
    const before = Number(psql("SELECT count(*) FROM trades WHERE tx_signature IS NULL"));
    const r = await runCase(W1, W1S, W1C, "C4e NULL tx_signature", s, [() => insertTradeRows([row(s, { tx_signature: null })])], 0, () => true);
    expect(Number(psql("SELECT count(*) FROM trades WHERE tx_signature IS NULL"))).toBe(before);
    expect(r.calls[0]).toMatch(/^throw trade row is missing tx_signature/);
  });

  // ---------- W2 insertTradeRow ----------
  it("W2 C1 new row", async () => {
    const s = newSig();
    const r = await runCase(W2, W2S, null, "C1 new row", s, [() => insertTradeRow(row(s))], 1, (c) => c[0] === "ok true");
    expect(r.outcome).toBe("accepted");
  });
  it("W2 C2 exact duplicate", async () => {
    const s = newSig();
    const r = await runCase(W2, W2S, null, "C2 exact duplicate", s, [() => insertTradeRow(row(s)), () => insertTradeRow(row(s))], 1, (c) => c[0] === "ok true" && c[1] === "ok false");
    expect(r.outcome).toBe("accepted");
  });
  it("W2 C2b same key, different payload", async () => {
    const s = newSig();
    const r = await runCase(W2, W2S, null, "C2b same key diff payload", s, [() => insertTradeRow(row(s)), () => insertTradeRow(row(s, { price: 9 }))], 1, (c) => c[1] === "ok false", "first write kept");
    expect(r.keys).toBe("0/0:1.5");
  });
  it("W2 C3 same signature, different leg", async () => {
    const s = newSig();
    const r = await runCase(W2, W2S, null, "C3 same sig diff leg", s, [() => insertTradeRow(row(s)), () => insertTradeRow(row(s, { leg_index: 1 }))], 2, (c) => c[0] === "ok true" && c[1] === "ok true");
    expect(r.outcome).toBe("accepted");
  });
  it("W2 C3b same signature, different asset", async () => {
    const s = newSig();
    const r = await runCase(W2, W2S, null, "C3b same sig diff asset", s, [() => insertTradeRow(row(s)), () => insertTradeRow(row(s, { asset_index: 1 }))], 2, (c) => c[1] === "ok true");
    expect(r.outcome).toBe("accepted");
  });
  it("W2 C4 NULL leg_index", async () => {
    const s = newSig();
    const r = await runCase(W2, W2S, null, "C4 NULL leg_index", s, [() => insertTradeRow(row(s, { leg_index: null as any }))], 0, () => true);
    expect(r.stored).toBe(0);
  });
  it("W2 C4b NULL asset_index", async () => {
    const s = newSig();
    const r = await runCase(W2, W2S, null, "C4b NULL asset_index", s, [() => insertTradeRow(row(s, { asset_index: null as any }))], 0, () => true);
    expect(r.stored).toBe(0);
  });
  it("W2 C4c leg_index omitted (undefined)", async () => {
    const s = newSig();
    const bad = row(s); delete (bad as any).leg_index;
    const r = await runCase(W2, W2S, null, "C4c undefined leg_index", s, [() => insertTradeRow(bad), () => insertTradeRow({ ...bad, price: 9 })], 1, (c) => c[0] === "ok true" && c[1] === "ok false",
      "key omitted -> DB DEFAULT leg_index 0; a 2nd distinct leg also missing it would dedupe onto (sig,a,0). Unreachable: IndexerTradeRow.leg_index is `number`, every producer sets it");
    expect(r.keys).toBe("0/0:1.5");
  });
  it("W1 C4f undefined leg_index, single-row batch", async () => {
    const s = newSig();
    const bad = row(s); delete (bad as any).leg_index;
    const r = await runCase(W1, W1S, W1C, "C4f undefined leg_index, 1-row batch", s, [() => insertTradeRows([bad])], 0, () => true,
      "array body: PostgREST fills a missing key with NULL (no Prefer missing=default) -> 23502, unlike W2's object body");
    expect(r.outcome).toBe("refused-loud");
  });
  it("W2 C4e NULL signature", async () => {
    const s = newSig();
    const r = await runCase(W2, W2S, null, "C4e NULL tx_signature", s, [() => insertTradeRow(row(s, { tx_signature: null }))], 0, () => true);
    expect(r.calls[0]).toMatch(/^throw trade row is missing tx_signature/);
  });

  // ---------- races: both writers, same key, concurrently ----------
  it("RACE 12 concurrent writes (6 W1 + 6 W2) same key", async () => {
    const s = newSig();
    const fns = Array.from({ length: 12 }, (_, i) => (i % 2 ? () => insertTradeRows([row(s)]) : () => insertTradeRow(row(s))));
    const calls = await Promise.all(fns.map((f) => attempt(f)));
    const news = calls.filter((c) => c === "ok true" || c === `ok [${k(s, 0, 0)}]`).length;
    const got = stored(s);
    results.push({ writer: "W1+W2", site: "both", onConflict: W1C, kase: "RACE 12 concurrent same key", calls, expected: 1, stored: got, keys: storedKeys(s),
      outcome: got === 1 && news === 1 ? "accepted" : got > 1 ? "SILENT-DUP" : got === 0 ? "SILENT-DROP" : `accepted rows, ${news} calls report new`, note: `calls reporting new=${news}` });
    expect(got).toBe(1);
  });

  // ---------- W3 backfill update ----------
  it("W3 update by id twice (no conflict target; never inserts)", async () => {
    const s = newSig();
    psql(`INSERT INTO trades (slab_address, trader, side, size, price, tx_signature) VALUES ('${SLAB}','tctwW3','long',1,0,'${s}')`);
    const id = psql(`SELECT id FROM trades WHERE tx_signature='${s}'`);
    const f = () => h.db.from("trades").update({ price: 7 }).eq("id", id).eq("network", "devnet").eq("price", 0).select("id")
      .then((v: any) => (v.error ? Promise.reject(new Error(`${v.error.code} ${v.error.message}`)) : v.data.length));
    const r = await runCase(W3, W3S, null, "update price 0->7 x2 (C1-C4 n/a: update only)", s, [f, f], 1, (c) => c[0] === "ok 1" && c[1] === "ok 0");
    expect(r.outcome).toBe("accepted");
  });

  // ---------- PGRST204 retry path (optional column missing): same conflict list, rewritten request ----------
  it("W1/W2 with size_provenance column missing (PGRST204 retry path): new, dup, diff leg", async () => {
    psql("ALTER TABLE trades RENAME COLUMN size_provenance TO size_provenance_hidden; NOTIFY pgrst, 'reload schema'");
    await new Promise((r) => setTimeout(r, 1500));
    try {
      resetProvenanceColumnProbe();
      const s = newSig();
      const r1 = await runCase(W1, W1S + " retry", W1C, "R1 new+dup+diff leg, column missing", s,
        [() => insertTradeRows([row(s)]), () => insertTradeRows([row(s)]), () => insertTradeRows([row(s, { leg_index: 1 })])], 2,
        (c) => c[0] === `ok [${k(s, 0, 0)}]` && c[1] === "ok []" && c[2] === `ok [${k(s, 0, 1)}]`);
      resetProvenanceColumnProbe();
      const s2 = newSig();
      const r2 = await runCase(W2, W2S + " retry", null, "R1 new+dup+diff leg, column missing", s2,
        [() => insertTradeRow(row(s2)), () => insertTradeRow(row(s2)), () => insertTradeRow(row(s2, { leg_index: 1 }))], 2,
        (c) => c[0] === "ok true" && c[1] === "ok false" && c[2] === "ok true");
      expect(r1.outcome).toBe("accepted");
      expect(r2.outcome).toBe("accepted");
    } finally {
      psql("ALTER TABLE trades RENAME COLUMN size_provenance_hidden TO size_provenance; NOTIFY pgrst, 'reload schema'");
      resetProvenanceColumnProbe();
    }
  });

  // ---------- controls: the harness can see a wrong conflict list ----------
  for (const [cols, want] of [
    ["leg_index,asset_index,tx_signature", "accepted"],
    ["tx_signature,leg_index", "42P10"],
    ["tx_signature,asset_index,leg_index,network", "42P10"],
    ["tx_signature", "42P10"],
  ] as const) {
    it(`control onConflict=${cols} -> ${want}`, async () => {
      await new Promise((r) => setTimeout(r, 500));
      const s = newSig();
      const f = () => h.db.from("trades").upsert([{ slab_address: SLAB, trader: "tctwC", side: "long", size: "1", price: 1, fee: 0, tx_signature: s, asset_index: 0, leg_index: 0, network: "devnet" }], { onConflict: cols, ignoreDuplicates: true }).select("tx_signature")
        .then((v: any) => (v.error ? Promise.reject(new Error(`${v.error.code} ${v.error.message}`)) : v.data.length));
      const r = await runCase("control", "raw upsert", cols, "new + exact dup", s, [f, f], want === "accepted" ? 1 : 0, (c) => c[0] === "ok 1" && c[1] === "ok 0");
      expect(r.outcome).toBe(want);
    });
  }

  it("write results", () => {
    fs.writeFileSync(OUT, JSON.stringify({ pg: psql("SELECT current_setting('server_version')"), results }, null, 2));
  });
});
