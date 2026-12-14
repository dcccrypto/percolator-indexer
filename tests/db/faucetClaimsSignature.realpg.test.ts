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
import os from "node:os";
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
    data = fs.mkdtempSync(path.join(os.tmpdir(), "fcsigpg-"));
    sock = fs.mkdtempSync("/tmp/fcsig-");
    port = await new Promise<number>((r) => { const s = net.createServer(); s.listen(0, "127.0.0.1", () => { const p = (s.address() as net.AddressInfo).port; s.close(() => r(p)); }); });
    const cluster = path.join(data, "pg");
    let r = run("initdb", ["-D", cluster, "-U", "postgres", "-A", "trust", "--wal-segsize=1"]);
    if (r.status !== 0) throw new Error(`initdb: ${r.stderr}`);
    r = run("pg_ctl", ["-D", cluster, "-w", "-l", path.join(data, "log"), "-o", `-p ${port} -k ${sock} -c listen_addresses=''`, "start"]);
    if (r.status !== 0) throw new Error(`pg_ctl: ${r.stderr}`);
    must(STUB);
    for (const file of fs.readdirSync(MIGRATIONS).filter((f) => f.endsWith(".sql")).sort()) {
      const a = run("psql", [...psqlArgs(), "-f", path.join(MIGRATIONS, file)]);
      applied.push({ file, ok: a.status === 0, err: a.status === 0 ? "" : a.stderr });
    }
  }, T);

  afterAll(() => {
    if (data) run("pg_ctl", ["-D", path.join(data, "pg"), "-m", "immediate", "stop"]);
    for (const d of [data, sock]) if (d) fs.rmSync(d, { recursive: true, force: true });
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
    for (let i = 0; i < 5; i++) {
      const W = `RaceWallet${i}`;
      // The barrier: hold the exclusive advisory lock while both racers queue on it, then let both go at once.
      const ctl = spawn(path.join(BIN, "psql"), [...psqlArgs(), "-c", "SELECT pg_advisory_lock(4242)", "-c", "SELECT pg_sleep(1)"], { env });
      const ctlDone = new Promise((r) => ctl.on("close", r));
      await new Promise((r) => setTimeout(r, 300));
      const res = await Promise.all([racer(W), racer(W)]);
      await ctlDone;
      expect(res.map((x) => x.rc).sort()).toEqual([0, 1]);
      expect(res.find((x) => x.rc !== 0)!.err).toMatch(/ERROR:\s+23505: duplicate key value violates unique constraint "faucet_claims_wallet_fund_type_key"/);
      expect(must(`SELECT count(*) FROM faucet_claims WHERE wallet = '${W}'`)).toBe("1");
    }
  }, T);
});
