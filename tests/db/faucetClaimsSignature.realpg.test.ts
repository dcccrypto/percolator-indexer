/**
 * faucet_claims vs what the launch app does today, on a real Postgres 16 with EVERY supabase/migrations file applied.
 *
 * 20260729150000_restore_app_tables.sql re-created faucet_claims for the app's faucet gate. The app's RC21 path
 * (percolator-launch feat/v22-app 39ae7afc, app/lib/faucet-rate-gate.ts) now also does, as service_role:
 *   recordFaucetClaimSignature: UPDATE faucet_claims SET signature = $sig WHERE id = $claimId
 *   releaseFaucetClaimStrict:   DELETE FROM faucet_claims WHERE signature = $sig RETURNING id
 * Without a `signature` column both fail (42703), so a pending claim whose mint fails on chain is never given back
 * and the wallet stays locked out for 24 h. Also checks the INSERT-as-gate race the gate relies on: two sessions,
 * exactly one winner, the other 23505.
 * Skips itself when no Postgres binaries are found (FAUCET_SIG_PG_BIN overrides the path), so CI without Postgres
 * stays green.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import path from "node:path";

const BIN = process.env.FAUCET_SIG_PG_BIN || "/opt/homebrew/opt/postgresql@16/bin";
const HAVE_PG = fs.existsSync(path.join(BIN, "initdb"));
const MIGRATIONS = path.join(__dirname, "..", "..", "supabase", "migrations");
const FIX = "20261211000000_faucet_claims_signature.sql";
const T = 180_000;

let data = "", sock = "", port = 0;
const env = { ...process.env, LC_ALL: "C", LANG: "C" };
const run = (cmd: string, args: string[], input?: string) => spawnSync(path.join(BIN, cmd), args, { input, encoding: "utf8", env });
const psqlArgs = () => ["-X", "-q", "-At", "-h", sock, "-p", String(port), "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1"];
const psql = (q: string) => {
  const r = run("psql", psqlArgs(), "\\set VERBOSITY verbose\n" + q + "\n");
  const code = (r.stderr ?? "").match(/ERROR:\s+([0-9A-Z]{5}):/)?.[1] ?? null;
  return { out: (r.stdout ?? "").trim(), err: r.stderr ?? "", ok: r.status === 0, code };
};
const must = (q: string) => { const r = psql(q); if (!r.ok) throw new Error(`${q.slice(0, 80)}: ${r.err}`); return r.out; };
const asRole = (role: string, q: string) => psql(`BEGIN; SET LOCAL ROLE ${role}; ${q}; COMMIT;`);

// Supabase's API roles (service_role bypasses RLS) and the realtime publication 20260729140000 alters.
const STUB = `
CREATE ROLE anon NOLOGIN NOINHERIT; CREATE ROLE authenticated NOLOGIN NOINHERIT;
CREATE ROLE service_role NOLOGIN NOINHERIT BYPASSRLS;
GRANT USAGE ON SCHEMA public TO anon, authenticated, service_role;
CREATE SCHEMA extensions; CREATE EXTENSION pgcrypto SCHEMA extensions;
CREATE PUBLICATION supabase_realtime;`;

const applied: { file: string; ok: boolean; err: string }[] = [];

describe.skipIf(!HAVE_PG)("faucet_claims after all migrations: the app's RC21 signature path and the INSERT-as-gate race (real PG16)", () => {
  beforeAll(async () => {
    data = fs.mkdtempSync("/tmp/fcsigpg-");
    sock = fs.mkdtempSync("/tmp/fcsig-");
    port = await new Promise<number>((r) => { const s = net.createServer(); s.listen(0, "127.0.0.1", () => { const p = (s.address() as net.AddressInfo).port; s.close(() => r(p)); }); });
    const cluster = path.join(data, "pg");
    // initdb costs ~8 s of CPU under load, so run it once per host into a never-started template (built in a unique
    // dir, then renamed into place so concurrent runs can't see a half-built one) and APFS-clone it per run (under /tmp: cloning inside $TMPDIR takes ~3 s here, /tmp ~20 ms).
    const ver = (run("postgres", ["--version"]).stdout ?? "").trim().replace(/\W+/g, "_");
    const initArgs = ["-U", "postgres", "-A", "trust", "--wal-segsize=1", "--no-sync"];
    const tpl = path.join("/tmp", `fcsig-tpl-${process.getuid?.() ?? 0}-${ver}-${initArgs.join("").replace(/\W+/g, "")}`);
    if (!fs.existsSync(path.join(tpl, "PG_VERSION"))) {
      const tmp = `${tpl}.${process.pid}`;
      fs.rmSync(tmp, { recursive: true, force: true });
      const i = run("initdb", ["-D", tmp, ...initArgs]);
      if (i.status !== 0) throw new Error(`initdb: ${i.stderr}`);
      try { fs.renameSync(tmp, tpl); } catch { fs.rmSync(tmp, { recursive: true, force: true }); }
    }
    const cp = spawnSync("cp", ["-cR", tpl, cluster]);
    if (cp.status !== 0) { fs.rmSync(cluster, { recursive: true, force: true }); fs.cpSync(tpl, cluster, { recursive: true }); }
    const r = spawnSync(path.join(BIN, "pg_ctl"), ["-D", cluster, "-w", "-l", path.join(data, "log"), "-o", `-p ${port} -k ${sock} -c listen_addresses='' -c fsync=off -c synchronous_commit=off -c full_page_writes=off`, "start"], { env, stdio: "ignore" });
    if (r.status !== 0) throw new Error(`pg_ctl: ${fs.existsSync(path.join(data, "log")) ? fs.readFileSync(path.join(data, "log"), "utf8") : r.error}`);
    must(STUB);
    // One psql session for every migration (was one process per file). Each file is \i'd in order, with
    // ROLLBACK / DISCARD ALL between files so no session state leaks; errors are attributed to their file from stderr.
    const files = fs.readdirSync(MIGRATIONS).filter((f) => f.endsWith(".sql")).sort();
    // A file counts as applied only if its marker was printed AND no error line names it; a dead/failed psql fails all.
    const script = files.map((f) => `\\i ${path.join(MIGRATIONS, f)}\nROLLBACK;\nDISCARD ALL;\n\\echo @@applied ${f}\n`).join("");
    const a = spawnSync(path.join(BIN, "psql"), ["-X", "-q", "-At", "-h", sock, "-p", String(port), "-U", "postgres", "-d", "postgres"],
      { input: script, encoding: "utf8", env, maxBuffer: 256 * 1024 * 1024 }); // no ON_ERROR_STOP: keep going, attribute errors
    const errLines = (a.stderr ?? "").split("\n").filter((l) => /ERROR:|FATAL:|PANIC:|invalid command|psql: error/i.test(l));
    const marked = new Set((a.stdout ?? "").split("\n").filter((l) => l.startsWith("@@applied ")).map((l) => l.slice(10)));
    const dead = a.error || a.status !== 0 ? `psql exited ${a.status} ${a.error ?? ""}` : "";
    for (const file of files) {
      const mine = errLines.filter((l) => l.includes(path.join(MIGRATIONS, file) + ":"));
      const ok = mine.length === 0 && marked.has(file) && !dead;
      applied.push({ file, ok, err: [dead, ...(marked.has(file) ? [] : ["(no applied marker)"]), ...mine].filter(Boolean).join("\n") });
    }
    const stray = errLines.filter((l) => !files.some((f) => l.includes(path.join(MIGRATIONS, f) + ":")));
    if (stray.length) applied.push({ file: "(unattributed)", ok: false, err: stray.join("\n") });
  }, T);

  afterAll(() => {
    if (data) run("pg_ctl", ["-D", path.join(data, "pg"), "-m", "immediate", "stop"]);
    // stopped postmaster, so removal can finish after the test run returns (rm of ~1000 files is slow under load)
    const gone = [data, sock].filter(Boolean);
    if (gone.length) spawn("rm", ["-rf", ...gone], { detached: true, stdio: "ignore" }).unref();
  });

  it("every migration applies on a fresh database", () => {
    expect(applied.filter((a) => !a.ok)).toEqual([]);
    expect(applied.map((a) => a.file)).toContain(FIX);
  });

  it("faucet_claims has the nullable signature column and its partial index", () => {
    expect(must(`SELECT data_type || '/' || is_nullable FROM information_schema.columns WHERE table_name = 'faucet_claims' AND column_name = 'signature'`)).toBe("text/YES");
    expect(must(`SELECT indexdef FROM pg_indexes WHERE indexname = 'idx_faucet_claims_signature'`)).toMatch(/\(signature\) WHERE \(signature IS NOT NULL\)/);
  });

  it("service_role: gate INSERT, record the mint signature by id, release by signature, then the wallet can claim again", () => {
    const W = "RC21Wallet";
    const id = asRole("service_role", `INSERT INTO faucet_claims (wallet, fund_type, claimed_at) VALUES ('${W}', 'usdc', now()) RETURNING id`);
    expect(id.err).toBe("");
    const claimId = id.out.split("\n").find((l) => /^[0-9a-f-]{36}$/.test(l));
    expect(claimId).toBeTruthy();
    // recordFaucetClaimSignature (faucet-rate-gate.ts:203)
    const upd = asRole("service_role", `UPDATE faucet_claims SET signature = 'MintSig1' WHERE id = '${claimId}' RETURNING id`);
    expect({ code: upd.code, out: upd.out }).toEqual({ code: null, out: claimId });
    // releaseFaucetClaimStrict({ signature }) (faucet-rate-gate.ts:218-221): exactly this row
    const del = asRole("service_role", `DELETE FROM faucet_claims WHERE signature = 'MintSig1' RETURNING id`);
    expect({ code: del.code, out: del.out }).toEqual({ code: null, out: claimId });
    // tryFaucetGate step 2 again: the slot is free
    const again = asRole("service_role", `INSERT INTO faucet_claims (wallet, fund_type, claimed_at) VALUES ('${W}', 'usdc', now()) RETURNING id`);
    expect(again.code).toBeNull();
  });

  it("anon and authenticated still get 42501 on the new column (grants unchanged)", () => {
    for (const role of ["anon", "authenticated"]) {
      expect(asRole(role, `UPDATE faucet_claims SET signature = 'x' WHERE false`).code).toBe("42501");
      expect(asRole(role, `DELETE FROM faucet_claims WHERE signature = 'x'`).code).toBe("42501");
    }
  });

  it("the signature migration is a no-op when applied again (the app repo ships the same version)", () => {
    expect(fs.existsSync(path.join(MIGRATIONS, FIX))).toBe(true);
    const a = run("psql", [...psqlArgs(), "-f", path.join(MIGRATIONS, FIX)]);
    expect(a.status).toBe(0);
    expect(must(`SELECT count(*) FROM information_schema.columns WHERE table_name = 'faucet_claims' AND column_name = 'signature'`)).toBe("1");
  });

  it("INSERT-as-gate: two concurrent service_role sessions on one (wallet, fund_type) give exactly one winner, the other 23505", async () => {
    const racer = (W: string) => new Promise<{ rc: number; err: string }>((resolve) => {
      const p = spawn(path.join(BIN, "psql"), [...psqlArgs(), "-v", "VERBOSITY=verbose",
        "-c", "SET ROLE service_role", "-c", "SELECT pg_advisory_lock_shared(4242)",
        "-c", `INSERT INTO faucet_claims (wallet, fund_type, claimed_at) VALUES ('${W}', 'usdc', now())`], { env });
      let err = ""; p.stderr.on("data", (d) => { err += d; });
      p.on("close", (rc) => resolve({ rc: rc ?? -1, err }));
    });
    const N = 5;
    // The barrier: hold the exclusive advisory lock until every racer (2 per wallet, all 5 wallets at once) is queued
    // on it (polled from pg_locks, no fixed sleeps), then exit so all of them go at once.
    const ctl = spawn(path.join(BIN, "psql"), [...psqlArgs(), "-c", "SELECT pg_advisory_lock(4242)", "-c", "SELECT 'held'",
      "-c", `DO $$ DECLARE i int := 0; BEGIN WHILE (SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted) < ${2 * N} AND i < 1000 LOOP PERFORM pg_sleep(0.01); i := i + 1; END LOOP; END $$`], { env });
    const ctlDone = new Promise((r) => ctl.on("close", r));
    await new Promise<void>((r) => { let b = ""; ctl.stdout.on("data", (d) => { b += d; if (b.includes("held")) r(); }); ctl.on("close", () => r()); });
    const Ws = Array.from({ length: N }, (_, i) => `RaceWallet${i}`);
    const results = await Promise.all(Ws.map((W) => Promise.all([racer(W), racer(W)])));
    await ctlDone;
    Ws.forEach((W, i) => {
      const res = results[i];
      expect(res.map((x) => x.rc).sort()).toEqual([0, 1]);
      expect(res.find((x) => x.rc !== 0)!.err).toMatch(/ERROR:\s+23505: duplicate key value violates unique constraint "faucet_claims_wallet_fund_type_key"/);
      expect(must(`SELECT count(*) FROM faucet_claims WHERE wallet = '${W}'`)).toBe("1");
    });
  }, T);
});
