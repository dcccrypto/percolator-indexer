/**
 * Mutation killers for main() in src/scripts/backfill-lp-vault.ts (it auto-runs on import). Each
 * test names the mutants it fails; on the base suite these survived
 * (J-20261124-IDX-REPORT-LPVAULTBACKFILLARGSDRAINMUT):
 *   M01  --registry matched as a prefix (REG_A also drains REG_AB)
 *   M04  `if (failures > 0) process.exit(1)` removed     -> a failed vault exits 0
 *   M05  `failures++` removed                            -> a failed vault exits 0
 *   M06  `failures > 1`                                  -> one failed vault exits 0
 *   M08  --write folds into the memory store             -> nothing written, exit 0
 *   M09  a dry run builds the Supabase store             -> dry run writes the DB
 *   M10  ephemeralCursor false                           -> resumes from (and moves) the live cursor
 *   M11  only the first vault drained
 * Same mocks as tests/backfill-lp-vault-unmatched-registry.test.ts (RPC, DB and config all
 * mocked, no network), plus the LpVaultIndexer constructor options captured.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";

const h = vi.hoisted(() => ({
  listRegistries: vi.fn(),
  syncRegistry: vi.fn(),
  supabaseStoreCtor: vi.fn(),
  getSupabase: vi.fn(),
  loadPosition: vi.fn(),
  indexerOpts: vi.fn(),
}));

vi.mock("dotenv/config", () => ({}));
vi.mock("@solana/web3.js", async (orig) => ({ ...(await orig<typeof import("@solana/web3.js")>()), Connection: class {} }));
vi.mock("@percolatorct/shared", () => ({
  config: { rpcUrl: "http://mock.invalid", allProgramIds: ["FxfD37s1AZTeWfFQps9Zpebi2dNQ9QSSDtfMKdbsfKrD"] },
  getSupabase: h.getSupabase,
}));
vi.mock("../../src/network.js", () => ({ CURRENT_NETWORK: "devnet" }));
vi.mock("../../src/lpVault/chain.js", () => ({
  RpcLpVaultChain: class {
    listRegistries = h.listRegistries;
  },
}));
vi.mock("../../src/lpVault/store.js", () => ({
  MemoryLpVaultStore: class {
    events = new Map();
    positions = new Map();
    loadPosition = h.loadPosition;
  },
  SupabaseLpVaultStore: class {
    constructor() {
      h.supabaseStoreCtor();
    }
    loadPosition = h.loadPosition;
  },
}));
vi.mock("../../src/services/LpVaultIndexer.js", () => ({
  LpVaultIndexer: class {
    constructor(private opts: { chain: { listRegistries: (p: string[]) => Promise<unknown[]> }; programIds: string[] }) {
      h.indexerOpts(opts);
    }
    refreshRegistries() {
      return this.opts.chain.listRegistries(this.opts.programIds);
    }
    syncRegistry = h.syncRegistry;
  },
}));

const OK = { signatures: 0, backlog: 0, events: 0, users: [], reconciled: 0, reconcileSkipped: 0 };

/** Run main() to completion: it ends with exit(1), the dry-run summary log, or (write, success) the last sync. */
async function runScript(argv: string[], syncs: number) {
  const origArgv = process.argv;
  process.argv = ["node", "backfill-lp-vault.ts", ...argv];
  const exit = vi.spyOn(process, "exit").mockImplementation((() => undefined) as never);
  const err = vi.spyOn(console, "error").mockImplementation(() => {});
  const log = vi.spyOn(console, "log").mockImplementation(() => {});
  try {
    vi.resetModules();
    await import("../../src/scripts/backfill-lp-vault.js");
    await vi.waitFor(() => {
      if (h.syncRegistry.mock.calls.length < syncs && exit.mock.calls.length === 0) throw new Error("not settled");
    });
    // let main() finish its tail (position logs, dry-run summary, exit check) after the last sync
    await new Promise((r) => setTimeout(r, 20));
    return { exit, err, log };
  } finally {
    process.argv = origArgv;
  }
}

describe("backfill-lp-vault main() killers", () => {
  beforeEach(() => {
    Object.values(h).forEach((f) => f.mockReset());
    h.listRegistries.mockResolvedValue([
      { registry: "REG_A", market: "MKT_A" },
      { registry: "REG_B", market: "MKT_B" },
    ]);
  });
  afterEach(() => vi.restoreAllMocks());

  it("M04/M05/M11: one vault failing still drains the others and exits 1", async () => {
    h.syncRegistry.mockImplementation(async (r: { registry: string }) => {
      if (r.registry === "REG_A") throw new Error("rpc boom");
      return OK;
    });
    const { exit, err } = await runScript([], 2);
    expect(h.syncRegistry.mock.calls.map((c) => c[0].registry)).toEqual(["REG_A", "REG_B"]);
    expect(err.mock.calls.some((c) => String(c[0]).includes("REG_A FAILED: rpc boom"))).toBe(true);
    expect(exit).toHaveBeenCalledWith(1);
  });

  it("M06: a single failed vault (only one selected) exits 1", async () => {
    h.syncRegistry.mockRejectedValue(new Error("rpc boom"));
    const { exit } = await runScript(["--registry", "REG_B"], 1);
    expect(h.syncRegistry).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(1);
  });

  it("M01: --registry is an exact match, not a prefix", async () => {
    h.listRegistries.mockResolvedValue([
      { registry: "REG_A", market: "MKT_A" },
      { registry: "REG_AB", market: "MKT_AB" },
    ]);
    h.syncRegistry.mockResolvedValue(OK);
    const { exit } = await runScript(["--registry", "REG_A"], 1);
    expect(h.syncRegistry.mock.calls.map((c) => c[0].registry)).toEqual(["REG_A"]);
    expect(exit).not.toHaveBeenCalled();
  });

  it("M08: --write uses the Supabase store", async () => {
    h.syncRegistry.mockResolvedValue(OK);
    await runScript(["--write"], 2);
    expect(h.supabaseStoreCtor).toHaveBeenCalledTimes(1);
    expect(h.getSupabase).toHaveBeenCalledTimes(1);
  });

  it("M09: a dry run never constructs the Supabase store", async () => {
    h.syncRegistry.mockResolvedValue(OK);
    const { log } = await runScript([], 2);
    expect(h.getSupabase).not.toHaveBeenCalled();
    expect(h.supabaseStoreCtor).not.toHaveBeenCalled();
    expect(log.mock.calls.some((c) => String(c[0]).includes("NOT written"))).toBe(true);
  });

  it("M10: the indexer is built with ephemeralCursor (full history, live cursor untouched)", async () => {
    h.syncRegistry.mockResolvedValue(OK);
    await runScript([], 2);
    expect(h.indexerOpts).toHaveBeenCalledTimes(1);
    expect(h.indexerOpts.mock.calls[0][0].ephemeralCursor).toBe(true);
  });
});
