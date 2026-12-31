/** src/lean/config.ts + service.ts: the same code runs on devnet and mainnet-beta; a mis-pointed run fails closed. */
import { describe, expect, it } from "vitest";
import { spawn } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { bindStoreCluster, corsHeader, GENESIS, normalizeCluster, programsOf, resolveLeanConfig, unsetPaths } from "../../src/lean/config.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";

const DEV = JSON.parse(fs.readFileSync(path.join(__dirname, "fixtures/stack-manifest.devnet.json"), "utf8"));
/** a complete mainnet-beta manifest: the devnet fixture with the mainnet cluster constants (ids are the fixture's: only shape matters here) */
const mainnet = (over: Record<string, unknown> = {}) => ({ ...structuredClone(DEV), network: "mainnet-beta", genesisHash: GENESIS["mainnet-beta"], mint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", pythFeeds: Object.fromEntries(Object.entries(DEV.pythFeeds).map(([k, v]: [string, any]) => [k, { ...v, mode: "mainnet-sponsored" }])), ...over });
const MAIN_ENV = { LEAN_CLUSTER: "mainnet-beta", LEAN_RPC_URL: "https://rpc.example.invalid/key-abcdef123456" };

describe("cluster resolution", () => {
  it("devnet manifest, no env: devnet defaults as before", () => {
    const c = resolveLeanConfig(DEV, {});
    expect(c.cluster).toBe("devnet");
    expect(c.genesis).toBe(GENESIS.devnet);
    expect(c.urls).toEqual(["https://api.devnet.solana.com", "https://devnet.rpcpool.com"]);
    expect(c.corsOrigins).toEqual(["*"]);
  });
  it("mainnet manifest needs LEAN_CLUSTER=mainnet-beta (explicit) and LEAN_RPC_URL (no default endpoint)", () => {
    expect(() => resolveLeanConfig(mainnet(), { LEAN_RPC_URL: "https://x.example.invalid" })).toThrow(/needs LEAN_CLUSTER=mainnet-beta/);
    expect(() => resolveLeanConfig(mainnet(), { LEAN_CLUSTER: "mainnet-beta" })).toThrow(/LEAN_RPC_URL is required on mainnet-beta/);
    const c = resolveLeanConfig(mainnet(), MAIN_ENV);
    expect(c.cluster).toBe("mainnet-beta"); expect(c.genesis).toBe(GENESIS["mainnet-beta"]);
    expect(c.urls).toEqual([MAIN_ENV.LEAN_RPC_URL]); // no devnet fallback sneaks in
    expect(c.corsOrigins).toBeNull();
  });
  it("LEAN_CLUSTER disagreeing with the manifest is refused, both ways", () => {
    expect(() => resolveLeanConfig(DEV, { LEAN_CLUSTER: "mainnet-beta" })).toThrow(/LEAN_CLUSTER=mainnet-beta but the stack manifest is devnet/);
    expect(() => resolveLeanConfig(mainnet(), { ...MAIN_ENV, LEAN_CLUSTER: "devnet" })).toThrow(/LEAN_CLUSTER=devnet but the stack manifest is mainnet-beta/);
    expect(() => resolveLeanConfig(DEV, { LEAN_CLUSTER: "moon" })).toThrow(/devnet \| mainnet-beta/);
    expect(normalizeCluster("mainnet")).toBe("mainnet-beta");
  });
  it("the manifest genesisHash must be the cluster's own", () => {
    expect(() => resolveLeanConfig(mainnet({ genesisHash: GENESIS.devnet }), MAIN_ENV)).toThrow(/genesisHash .* is not mainnet-beta's/);
    expect(() => resolveLeanConfig({ ...DEV, genesisHash: GENESIS["mainnet-beta"] }, {})).toThrow(/genesisHash .* is not devnet's/);
    const noGenesis = { ...DEV }; delete (noGenesis as any).genesisHash;
    expect(() => resolveLeanConfig(noGenesis, {})).toThrow(/genesisHash/);
  });
  it("a mainnet manifest with UNSET values or a mock mode is refused", () => {
    expect(() => resolveLeanConfig(mainnet({ funder: "UNSET" }), MAIN_ENV)).toThrow(/UNSET value\(s\) \(first: funder\)/);
    const p = mainnet(); (p as any).programs.launcher.id = "<from deploy plan>";
    expect(() => resolveLeanConfig(p, MAIN_ENV)).toThrow(/programs\.launcher\.id/);
    const m = mainnet(); (m as any).pythFeeds.SOL.mode = "mock";
    expect(() => resolveLeanConfig(m, MAIN_ENV)).toThrow(/mock mode \(pythFeeds\.SOL\.mode\)/);
    expect(unsetPaths({ a: { b: "UNSET" }, c: "ok" })).toEqual(["a.b"]);
    expect(() => resolveLeanConfig(mainnet(), MAIN_ENV)).not.toThrow();
    expect(() => resolveLeanConfig(DEV, {})).not.toThrow(); // devnet is not held to the release rules
  });
  it("RPC urls come from env only; fallbacks `off`, a file, https on mainnet", () => {
    expect(resolveLeanConfig(DEV, { LEAN_RPC_URL: "https://a.example.invalid/k", LEAN_RPC_FALLBACKS: "off" }).urls).toEqual(["https://a.example.invalid/k"]);
    const c = resolveLeanConfig(mainnet(), { ...MAIN_ENV, LEAN_RPC_FALLBACKS: "https://b.example.invalid, https://c.example.invalid", LEAN_RPC_FALLBACK_FILE: "/f" }, () => "https://d.example.invalid/k2\nignored");
    expect(c.urls).toEqual([MAIN_ENV.LEAN_RPC_URL, "https://b.example.invalid", "https://c.example.invalid", "https://d.example.invalid/k2"]);
    expect(() => resolveLeanConfig(mainnet(), { ...MAIN_ENV, LEAN_RPC_URL: "http://rpc.example.invalid" })).toThrow(/must be https/);
    expect(resolveLeanConfig(mainnet(), { ...MAIN_ENV, LEAN_RPC_URL: "http://127.0.0.1:8899", LEAN_RPC_FALLBACKS: "off" }).urls).toEqual(["http://127.0.0.1:8899"]);
    expect(() => resolveLeanConfig(DEV, { LEAN_RPC_URL: "ftp://x" })).toThrow(/http\(s\)/);
  });
  it("CORS: devnet open by default, mainnet none unless named", () => {
    expect(corsHeader(resolveLeanConfig(DEV, {}).corsOrigins, "https://app.example")).toBe("*");
    expect(corsHeader(resolveLeanConfig(mainnet(), MAIN_ENV).corsOrigins, "https://app.example")).toBeNull();
    const o = resolveLeanConfig(mainnet(), { ...MAIN_ENV, LEAN_INDEXER_CORS_ORIGINS: "https://app.example, https://b.example" }).corsOrigins;
    expect(corsHeader(o, "https://app.example")).toBe("https://app.example");
    expect(corsHeader(o, "https://evil.example")).toBeNull();
    expect(corsHeader(["*"], undefined)).toBe("*");
  });
});

describe("program ids come from the manifest", () => {
  it("devnet fixture: the same set the service always used", () => {
    const { programs, sources } = programsOf(DEV);
    expect(programs.core).toBe(DEV.programs.percolator.id);
    expect(programs.riskController).toBe(DEV.programs.risk_controller.id);
    expect(sources).toEqual([DEV.dex, DEV.programs.launcher.id, DEV.programs.risk_controller.id, DEV.programs.percolator_vault.id, DEV.programs.insurance_module.id]);
  });
  it("RiskController NOT_DEPLOYED (open release-set decision): neither decoded nor polled; a core program missing is fatal", () => {
    const m = structuredClone(DEV); for (const f of Object.keys(m.programs.risk_controller)) if (["id", "programData", "sha256", "len", "upgradeAuthority"].includes(f)) m.programs.risk_controller[f] = "NOT_DEPLOYED";
    const { programs, sources } = programsOf(m);
    expect(programs.riskController).toBeUndefined();
    expect(sources).toEqual([DEV.dex, DEV.programs.launcher.id, DEV.programs.percolator_vault.id, DEV.programs.insurance_module.id]);
    const n = structuredClone(DEV); n.programs.launcher.id = "NOT_DEPLOYED";
    expect(() => programsOf(n)).toThrow(/programs\.launcher\.id/);
    const u = structuredClone(DEV); u.programs.percolator.id = "UNSET";
    expect(() => programsOf(u)).toThrow(/programs\.percolator\.id/);
  });
});

describe("review notes (PR 579 review)", () => {
  it("UNSET-like placeholders are found whatever their case or padding", () => {
    expect(unsetPaths({ a: "unset", b: " TBD ", c: "<from deploy plan>", d: "ChangeMe", e: "real" })).toEqual(["a", "b", "c", "d"]);
  });
  it("a manifest with no programs.risk_controller entry is refused (NOT_DEPLOYED must be explicit)", () => {
    const m = JSON.parse(JSON.stringify(DEV)); delete m.programs.risk_controller;
    expect(() => programsOf(m)).toThrow(/risk_controller/);
    m.programs.risk_controller = { id: "NOT_DEPLOYED" };
    expect(programsOf(m).programs.riskController).toBeUndefined();
  });
  it("relayKUnitsFromSlot: absent stays absent, a slot is passed on, anything else is refused", () => {
    expect(programsOf(DEV)).not.toHaveProperty("relayKUnitsFromSlot");
    expect(programsOf({ ...DEV, relayKUnitsFromSlot: 430_000_000 }).relayKUnitsFromSlot).toBe(430_000_000);
    for (const bad of ["430000000", -1, 1.5, null]) expect(() => programsOf({ ...DEV, relayKUnitsFromSlot: bad })).toThrow(/relayKUnitsFromSlot/);
  });
});

describe("a database belongs to one cluster", () => {
  const tmp = () => path.join(fs.mkdtempSync(path.join(os.tmpdir(), "lean-idx-")), "x.sqlite");
  const cfg = (c: "devnet" | "mainnet-beta") => ({ cluster: c, genesis: GENESIS[c] });
  it("a fresh store is bound to the first cluster, and refused by the other", () => {
    const s = new LocalLeanStore(tmp());
    bindStoreCluster(s, cfg("devnet")); bindStoreCluster(s, cfg("devnet"));
    expect(s.getMeta("genesis")).toBe(GENESIS.devnet);
    expect(() => bindStoreCluster(s, cfg("mainnet-beta"))).toThrow(/belongs to another cluster/);
    const m = new LocalLeanStore(tmp()); bindStoreCluster(m, cfg("mainnet-beta"));
    expect(() => bindStoreCluster(m, cfg("devnet"))).toThrow(/belongs to another cluster/);
  });
  it("a pre-binding store with history is devnet's: adopted by devnet, refused by mainnet", () => {
    const s = new LocalLeanStore(tmp()); s.markSeen("sig1", 5);
    expect(() => bindStoreCluster(s, cfg("mainnet-beta"))).toThrow(/before cluster binding/);
    expect(s.getMeta("genesis")).toBeNull();
    bindStoreCluster(s, cfg("devnet")); expect(s.getMeta("genesis")).toBe(GENESIS.devnet);
  });
});

/** the real service process against a fake JSON-RPC node */
async function fakeNode(genesis: string): Promise<{ url: string; close: () => void }> {
  const srv = http.createServer((req, res) => {
    let b = ""; req.on("data", (d) => (b += d)); req.on("end", () => {
      const q = JSON.parse(b || "{}"), one = (r: any) => (r.method === "getGenesisHash" ? { jsonrpc: "2.0", id: r.id, result: genesis } : r.method === "getSignaturesForAddress" ? { jsonrpc: "2.0", id: r.id, result: [] } : { jsonrpc: "2.0", id: r.id, result: null });
      res.writeHead(200, { "content-type": "application/json" }); res.end(JSON.stringify(Array.isArray(q) ? q.map(one) : one(q)));
    });
  });
  await new Promise<void>((r) => srv.listen(0, "127.0.0.1", () => r()));
  return { url: `http://127.0.0.1:${(srv.address() as any).port}`, close: () => srv.close() };
}
function runService(stack: unknown, env: Record<string, string>, dir: string, ms = 6000): Promise<{ code: number | null; out: string; db: string }> {
  const sf = path.join(dir, "stack.json"), db = path.join(dir, "idx.sqlite");
  fs.writeFileSync(sf, JSON.stringify(stack));
  return new Promise((resolve) => {
    const p = spawn(process.execPath, ["--import", "tsx", "src/lean/service.ts", "--stack", sf, "--db", db, "--port", "0"], { cwd: path.join(__dirname, "../.."), env: { PATH: process.env.PATH ?? "", ...env }, stdio: ["ignore", "pipe", "pipe"] });
    let out = ""; p.stdout.on("data", (d) => (out += d)); p.stderr.on("data", (d) => (out += d));
    const t = setTimeout(() => p.kill("SIGKILL"), ms);
    p.on("exit", (code) => { clearTimeout(t); resolve({ code, out, db }); });
    const poll = setInterval(() => { if (/lean indexer on/.test(out)) { clearInterval(poll); p.kill("SIGTERM"); } }, 100); p.on("exit", () => clearInterval(poll));
  });
}
describe("service process: fails closed before anything is read or written", () => {
  const dir = () => fs.mkdtempSync(path.join(os.tmpdir(), "lean-svc-"));
  it("mainnet manifest + mainnet node + LEAN_CLUSTER: starts; the database is bound to mainnet", async () => {
    const node = await fakeNode(GENESIS["mainnet-beta"]), d = dir();
    const r = await runService(mainnet(), { LEAN_CLUSTER: "mainnet-beta", LEAN_RPC_URL: node.url, LEAN_RPC_FALLBACKS: "off" }, d);
    node.close();
    expect(r.out).toMatch(/lean indexer on/);
    expect(new LocalLeanStore(r.db).getMeta("genesis")).toBe(GENESIS["mainnet-beta"]);
  }, 20_000);
  it("mainnet manifest + a DEVNET node: refused", async () => {
    const node = await fakeNode(GENESIS.devnet);
    const r = await runService(mainnet(), { LEAN_CLUSTER: "mainnet-beta", LEAN_RPC_URL: node.url, LEAN_RPC_FALLBACKS: "off" }, dir());
    node.close();
    expect(r.code).toBe(1); expect(r.out).toMatch(/not the stack's mainnet-beta cluster/);
  }, 20_000);
  it("devnet manifest + a MAINNET node: refused", async () => {
    const node = await fakeNode(GENESIS["mainnet-beta"]);
    const r = await runService(DEV, { LEAN_RPC_URL: node.url, LEAN_RPC_FALLBACKS: "off" }, dir());
    node.close();
    expect(r.code).toBe(1); expect(r.out).toMatch(/not the stack's devnet cluster/);
  }, 20_000);
  it("mainnet manifest without LEAN_CLUSTER / with UNSET values: refused, no database file is created", async () => {
    const node = await fakeNode(GENESIS["mainnet-beta"]);
    const d1 = dir(), a = await runService(mainnet(), { LEAN_RPC_URL: node.url }, d1);
    expect(a.code).toBe(1); expect(a.out).toMatch(/needs LEAN_CLUSTER=mainnet-beta/); expect(fs.existsSync(a.db)).toBe(false);
    const d2 = dir(), b = await runService(mainnet({ relayRegistrar: "UNSET" }), { LEAN_CLUSTER: "mainnet-beta", LEAN_RPC_URL: node.url }, d2);
    node.close();
    expect(b.code).toBe(1); expect(b.out).toMatch(/UNSET value/); expect(fs.existsSync(b.db)).toBe(false);
  }, 20_000);
  it("a database that served devnet is refused on mainnet", async () => {
    const d = dir(), node = await fakeNode(GENESIS["mainnet-beta"]);
    const s = new LocalLeanStore(path.join(d, "idx.sqlite")); bindStoreCluster(s, { cluster: "devnet", genesis: GENESIS.devnet }); s.db.close();
    const r = await runService(mainnet(), { LEAN_CLUSTER: "mainnet-beta", LEAN_RPC_URL: node.url, LEAN_RPC_FALLBACKS: "off" }, d);
    node.close();
    expect(r.code).toBe(1); expect(r.out).toMatch(/belongs to another cluster/);
  }, 20_000);
  it("a database that another decoder wrote is refused with one sentence, exit code 1, and stays as it is; the same start with a new file runs, and runs again", async () => {
    const node = await fakeNode(GENESIS.devnet), env = { LEAN_RPC_URL: node.url, LEAN_RPC_FALLBACKS: "off" };
    for (const d of [dir(), path.join(dir(), "d".repeat(200))]) { // the advice stands last, and a long path does not cut it off
    fs.mkdirSync(d, { recursive: true }); const file = path.join(d, "idx.sqlite"), old = new DatabaseSync(file);
    old.exec(`PRAGMA journal_mode=WAL; BEGIN; ${fs.readFileSync(path.join(__dirname, "fixtures/older-file.sql"), "utf8")} COMMIT;`); old.close();
    const before = fs.readFileSync(file), r = await runService(DEV, env, d);
    expect(r.code).toBe(1); expect(r.out).not.toMatch(/lean indexer on/);
    expect(r.out.match(/^FATAL.*$/gm)).toEqual([expect.stringMatching(/^FATAL refusing the --db file, nothing was touched \(it does not carry this version's mark: .*\): give a new path, the history is read again from the chain$/)]);
    expect(fs.readFileSync(file).equals(before)).toBe(true); expect(fs.readdirSync(d).sort()).toEqual(["idx.sqlite", "stack.json"]);
    }
    const fresh = dir(); for (let i = 0; i < 2; i++) { const s = await runService(DEV, env, fresh); expect(s.code).toBe(0); expect(s.out).toMatch(/lean indexer on/); }
    node.close();
  }, 30_000);
  it("the RPC url (with its key) is never printed", async () => {
    const node = await fakeNode(GENESIS.devnet);
    const r = await runService(mainnet(), { LEAN_CLUSTER: "mainnet-beta", LEAN_RPC_URL: node.url + "/secretkey123456", LEAN_RPC_FALLBACKS: "off" }, dir());
    node.close();
    expect(r.out).not.toContain("secretkey123456");
  }, 20_000);
});
