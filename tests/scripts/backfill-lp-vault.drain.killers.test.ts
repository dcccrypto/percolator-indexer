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
import { describe, it, expect, vi, beforeAll, beforeEach, afterEach } from "vitest";

const h = vi.hoisted(() => ({
  listRegistries: vi.fn(),
  syncRegistry: vi.fn(),
  supabaseStoreCtor: vi.fn(),
  getSupabase: vi.fn(),
  loadPosition: vi.fn(),
  indexerOpts: vi.fn(),
}));
/** set per run by runScript; called after every sync, exit and log (not a mock, so kept out of `h`) */
const hook = vi.hoisted(() => ({ onActivity: () => {} }));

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
    kind = "memory";
    events = new Map();
    positions = new Map();
    loadPosition = h.loadPosition;
  },
  SupabaseLpVaultStore: class {
    constructor() {
      h.supabaseStoreCtor();
    }
    kind = "supabase";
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
    async syncRegistry(r: unknown) {
      try {
        return await h.syncRegistry(r);
      } finally {
        hook.onActivity();
      }
    }
  },
}));

const OK = { signatures: 0, backlog: 0, events: 0, users: [], reconciled: 0, reconcileSkipped: 0 };

type Spies = { exit: { mock: { calls: unknown[][] } }; log: { mock: { calls: unknown[][] } } };
const exited = (s: Spies) => s.exit.mock.calls.length > 0;
const dryRunDone = (s: Spies) => exited(s) || s.log.mock.calls.some((c) => String(c[0]).includes("NOT written"));
const synced = (n: number) => (s: Spies) => exited(s) || h.syncRegistry.mock.calls.length >= n;

/**
 * Run main() until `done` sees its end signal (an exit call, the dry-run summary log, or for a
 * successful --write the last sync). Event-driven: the exit/log spies and the indexer's
 * syncRegistry wrapper re-check `done`, so there is no polling interval and no fixed sleep. The
 * test's own 60 s timeout bounds a main() that never settles.
 */
async function runScript(argv: string[], done: (s: Spies) => boolean) {
  const origArgv = process.argv;
  process.argv = ["node", "backfill-lp-vault.ts", ...argv];
  let settle!: () => void;
  const settled = new Promise<void>((r) => (settle = r));
  const check = () => {
    if (done({ exit, log })) settle();
  };
  const exit = vi.spyOn(process, "exit").mockImplementation((() => {
    check();
    return undefined;
  }) as never);
  const err = vi.spyOn(console, "error").mockImplementation(() => {});
  const log = vi.spyOn(console, "log").mockImplementation(() => {
    check();
  });
  hook.onActivity = check;
  try {
    vi.resetModules();
    await import("../../src/scripts/backfill-lp-vault.js");
    let bound: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        settled,
        new Promise<never>((_, rej) => (bound = setTimeout(() => rej(new Error("main() not settled")), 30_000))),
      ]);
    } finally {
      clearTimeout(bound);
    }
    // main()'s tail after the end signal is only microtasks (position logs, exit check): one
    // macrotask turn lets it finish
    await new Promise<void>((r) => setImmediate(r));
    return { exit, err, log };
  } finally {
    hook.onActivity = () => {};
    process.argv = origArgv;
  }
}

describe("backfill-lp-vault main() killers", { timeout: 60_000 }, () => {
  // Load the real @solana/web3.js once here: vi.resetModules() does not re-evaluate it, so the
  // first test is no longer charged a multi-second cold import on a loaded host.
  beforeAll(async () => {
    await import("@solana/web3.js");
  }, 60_000);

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
    const { exit, err } = await runScript([], synced(2));
    expect(h.syncRegistry.mock.calls.map((c) => c[0].registry)).toEqual(["REG_A", "REG_B"]);
    expect(err.mock.calls.some((c) => String(c[0]).includes("REG_A FAILED: rpc boom"))).toBe(true);
    expect(exit).toHaveBeenCalledWith(1);
  });

  it("M06: a single failed vault (only one selected) exits 1", async () => {
    h.syncRegistry.mockRejectedValue(new Error("rpc boom"));
    const { exit } = await runScript(["--registry", "REG_B"], synced(1));
    expect(h.syncRegistry).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(1);
  });

  it("M01: --registry is an exact match, not a prefix", async () => {
    h.listRegistries.mockResolvedValue([
      { registry: "REG_A", market: "MKT_A" },
      { registry: "REG_AB", market: "MKT_AB" },
    ]);
    h.syncRegistry.mockResolvedValue(OK);
    const { exit } = await runScript(["--registry", "REG_A"], dryRunDone);
    expect(h.syncRegistry.mock.calls.map((c) => c[0].registry)).toEqual(["REG_A"]);
    expect(exit).not.toHaveBeenCalled();
  });

  it("M08: --write uses the Supabase store", async () => {
    h.syncRegistry.mockResolvedValue(OK);
    const { exit } = await runScript(["--write"], synced(2));
    expect(exit).not.toHaveBeenCalled();
    expect(h.supabaseStoreCtor).toHaveBeenCalledTimes(1);
    expect(h.getSupabase).toHaveBeenCalledTimes(1);
    expect(h.indexerOpts.mock.calls[0][0].store.kind).toBe("supabase");
  });

  it("M09: a dry run never constructs the Supabase store", async () => {
    h.syncRegistry.mockResolvedValue(OK);
    const { log } = await runScript([], dryRunDone);
    expect(h.getSupabase).not.toHaveBeenCalled();
    expect(h.supabaseStoreCtor).not.toHaveBeenCalled();
    expect(h.indexerOpts.mock.calls[0][0].store.kind).toBe("memory");
    expect(log.mock.calls.some((c) => String(c[0]).includes("NOT written"))).toBe(true);
  });

  it("M10: the indexer is built with ephemeralCursor (full history, live cursor untouched)", async () => {
    h.syncRegistry.mockResolvedValue(OK);
    await runScript([], dryRunDone);
    expect(h.indexerOpts).toHaveBeenCalledTimes(1);
    expect(h.indexerOpts.mock.calls[0][0].ephemeralCursor).toBe(true);
  });
});
