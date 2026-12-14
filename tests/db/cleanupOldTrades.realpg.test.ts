/**
 * cleanup_old_trades(days_to_keep) against a real Postgres 16 with every supabase/migrations file applied.
 *
 * `trades` is the only record of a wallet's fills, and fetchTraderPositionEvidence sums the WHOLE history
 * of (trader, slab, asset) to resolve a RebalanceReduce (tag 44) into a written fill (side + size). The
 * baseline function deleted rows by index age, so after cleanup_old_trades(365) an old opening fill was
 * gone and the next tag-44 close was written with the wrong side and size; 0 or a negative value wiped
 * the whole table. This drives the REAL resolveRebalanceReduce through a getSupabase() stand-in that runs
 * the exact PostgREST-shaped read as SQL against the cluster.
 * Skips itself when no Postgres binaries are found (CLEANUP_PG_BIN overrides the path).
 */
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";

const BIN = process.env.CLEANUP_PG_BIN || "/opt/homebrew/opt/postgresql@16/bin";
const HAVE_PG = fs.existsSync(path.join(BIN, "initdb"));
const MIGRATIONS = path.join(__dirname, "..", "..", "supabase", "migrations");

const pg = vi.hoisted(() => ({ sql: (_q: string): { out: string; err: string; ok: boolean } => ({ out: "", err: "", ok: false }) }));

vi.mock("@percolatorct/shared", () => {
  const lit = (v: unknown) => (typeof v === "number" ? String(v) : `'${String(v).replace(/'/g, "''")}'`);
  // The one read shape traderNetPosition.ts uses: from(t).select(cols).eq/neq(...).order(col,{ascending}).range(a,b)
  const from = (table: string) => {
    let cols = "*";
    const where: string[] = [];
    let order = "";
    const q = {
      select: (c: string) => { cols = c; return q; },
      eq: (c: string, v: unknown) => { where.push(`${c} = ${lit(v)}`); return q; },
      neq: (c: string, v: unknown) => { where.push(`${c} IS DISTINCT FROM ${lit(v)}`); return q; },
      order: (c: string, o: { ascending?: boolean } = {}) => { order = ` ORDER BY ${c} ${o.ascending === false ? "DESC" : "ASC"}`; return q; },
      range: (a: number, b: number) => {
        const r = pg.sql(`SELECT coalesce(json_agg(t), '[]') FROM (SELECT ${cols} FROM ${table} WHERE ${where.join(" AND ") || "true"}${order} OFFSET ${a} LIMIT ${b - a + 1}) t`);
        return Promise.resolve(r.ok ? { data: JSON.parse(r.out.trim()), error: null } : { data: null, error: { message: r.err } });
      },
    };
    return q;
  };
  return {
    getSupabase: () => ({ from }),
    getNetwork: () => "devnet",
    createLogger: () => ({ warn: () => {}, error: () => {}, info: () => {}, debug: () => {} }),
  };
});

import { resolveRebalanceReduce } from "../../src/db/traderNetPosition.js";

let data = "", sock = "", port = 0;
const run = (cmd: string, args: string[], input?: string) =>
  spawnSync(path.join(BIN, cmd), args, { input, encoding: "utf8", env: { ...process.env, LC_ALL: "C", LANG: "C" } });
const psql = (q: string, extra: string[] = []) => {
  const r = run("psql", ["-X", "-q", "-At", "-h", sock, "-p", String(port), "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1", ...extra], q + ";\n");
  return { out: r.stdout ?? "", err: r.stderr ?? "", ok: r.status === 0 };
};
const must = (q: string) => { const r = psql(q); if (!r.ok) throw new Error(`${q.slice(0, 80)}: ${r.err}`); return r.out.trim(); };

const SLAB = "Slab1111111111111111111111111111111111111111";
// TraderA: long 100 (indexed 700 days ago) - short 30 (200 days ago) + long 5 (1 hour ago) = net long 75
const SEED: Array<[string, "long" | "short", number, string]> = [
  ["sig-open", "long", 100, "700 days"],
  ["sig-part", "short", 30, "200 days"],
  ["sig-recent", "long", 5, "1 hour"],
];
const reseed = () => must(
  `TRUNCATE trades; INSERT INTO trades (slab_address, trader, side, size, price, tx_signature, network, created_at) VALUES ` +
  SEED.map(([s, side, size, age]) => `('${SLAB}', 'TraderA', '${side}', ${size}, 1000, '${s}', 'devnet', now() - interval '${age}')`).join(", "),
);
const cleanup = (days: number) => psql(`SET ROLE service_role; SELECT public.cleanup_old_trades(${days})`);
const tag44 = () => resolveRebalanceReduce({
  trader: "TraderA", slabAddress: SLAB, assetIndex: 0, reduceQ: 50n, signature: "sig-close",
  txTimeSec: Math.floor(Date.now() / 1000) + 60, repeatInTx: false,
});

describe.skipIf(!HAVE_PG)("cleanup_old_trades vs the tag-44 net position (real Postgres, all migrations)", () => {
  beforeAll(async () => {
    data = fs.mkdtempSync(path.join(os.tmpdir(), "cot-pg-"));
    sock = fs.mkdtempSync("/tmp/cots-");
    port = await new Promise<number>((r) => { const s = net.createServer(); s.listen(0, "127.0.0.1", () => { const p = (s.address() as net.AddressInfo).port; s.close(() => r(p)); }); });
    const cluster = path.join(data, "pg");
    // initdb alone is 5-9 s on a loaded host, so it runs once per Postgres build into a never-started
    // template dir that every run copies. Roles, publication and all migrations are still applied fresh below.
    const ver = fs.realpathSync(BIN).replace(/[^A-Za-z0-9.]+/g, "_"); // Homebrew cellar path carries the full version
    const tmpl = path.join(os.tmpdir(), `cot-pg-template-${process.getuid?.() ?? 0}-${ver}`);
    if (!fs.existsSync(path.join(tmpl, "PG_VERSION"))) {
      const stage = `${tmpl}.${process.pid}.${Date.now()}`;
      const i = run("initdb", ["-D", stage, "-U", "postgres", "-A", "trust", "-N", "--wal-segsize=1"]);
      if (i.status !== 0) throw new Error(`initdb: ${i.stderr}`);
      try { fs.renameSync(stage, tmpl); } catch { fs.rmSync(stage, { recursive: true, force: true }); } // lost a race: use the winner's
    }
    // APFS clone (cp -c) copies the ~30 MB template ~3x faster than fs.cpSync; plain cp elsewhere.
    if (spawnSync("cp", ["-cR", tmpl, cluster]).status !== 0) {
      fs.rmSync(cluster, { recursive: true, force: true });
      fs.cpSync(tmpl, cluster, { recursive: true });
    }
    fs.chmodSync(cluster, 0o700);
    let r = run("pg_ctl", ["-D", cluster, "-w", "-l", path.join(data, "log"), "-o", `-p ${port} -k ${sock} -c listen_addresses='' -c fsync=off -c synchronous_commit=off -c full_page_writes=off -c max_connections=10 -c shared_buffers=8MB`, "start"]);
    if (r.status !== 0) throw new Error(`pg_ctl: ${r.stderr}`);
    pg.sql = (q) => psql(q);
    // Supabase API roles and the realtime publication the migrations expect.
    // One psql session: API roles + realtime publication the migrations expect, every migration, then the market row.
    const files = fs.readdirSync(MIGRATIONS).filter((f) => f.endsWith(".sql")).sort();
    const m = run("psql", ["-X", "-q", "-h", sock, "-p", String(port), "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1",
      "-c", `CREATE ROLE anon NOLOGIN NOINHERIT; CREATE ROLE authenticated NOLOGIN NOINHERIT;
      CREATE ROLE service_role NOLOGIN NOINHERIT BYPASSRLS; CREATE PUBLICATION supabase_realtime`,
      ...files.flatMap((f) => ["-f", path.join(MIGRATIONS, f)]),
      "-c", `INSERT INTO markets (slab_address, mint_address, deployer, network) VALUES ('${SLAB}', 'Mint', 'Dep', 'devnet')`]);
    if (m.status !== 0) throw new Error(`setup: ${m.stderr}`);
  }, 180_000);

  afterAll(() => {
    if (data) run("pg_ctl", ["-D", path.join(data, "pg"), "-m", "immediate", "-W", "stop"]);
    for (const d of [data, sock]) if (d) fs.rmSync(d, { recursive: true, force: true });
  });

  it("control: with the full history the close of a net long 75 is written as short 50", async () => {
    reseed();
    expect(await tag44()).toEqual({ ok: true, side: "short", sizeValue: 50n });
  });

  it.each([365, 0, -1])("cleanup_old_trades(%i) deletes no fill and the tag-44 close keeps its side and size", async (days) => {
    reseed();
    expect(cleanup(days).ok).toBe(false);
    expect(await tag44()).toEqual({ ok: true, side: "short", sizeValue: 50n });
    expect(Number(must("SELECT count(*) FROM trades"))).toBe(3);
  }, 30_000);

  it("refuses with an error that says why, so a scheduled caller fails loudly", () => {
    reseed();
    const r = cleanup(365);
    expect(r.ok).toBe(false);
    expect(r.err).toMatch(/cleanup_old_trades is disabled/);
  });

  it("stays service_role only", () => {
    expect(must(`SELECT has_function_privilege('anon','public.cleanup_old_trades(integer)','EXECUTE')||','||
      has_function_privilege('authenticated','public.cleanup_old_trades(integer)','EXECUTE')||','||
      has_function_privilege('service_role','public.cleanup_old_trades(integer)','EXECUTE')`)).toBe("false,false,true");
  });
});
