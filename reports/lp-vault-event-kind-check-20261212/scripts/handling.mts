// What the REAL LpVaultIndexer does when Postgres refuses an lp_vault_events insert.
//   LVEK_WT=<worktree> tsx handling.mts <outdir>
// Store: MemoryLpVaultStore for cursor/positions, but upsertEvents FIRST runs the exact PostgREST-shaped upsert
// (SupabaseLpVaultStore row mapping, json_populate_recordset ... ON CONFLICT DO NOTHING, as service_role) against
// the scratch PG16; on an error it throws the same "lp_vault_events upsert: <msg>" SupabaseLpVaultStore throws.
// Chain: fake, one registry per scenario, 3 txs (ok, BAD, ok), oldest -> newest. 4 ticks per scenario.
import { spawnSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const WT = process.env.LVEK_WT!;
const OUT = process.argv[2]!;
const HERE = dirname(fileURLToPath(import.meta.url));
const { LpVaultIndexer } = await import(join(WT, "src/services/LpVaultIndexer.ts"));
const { SupabaseLpVaultStore, MemoryLpVaultStore } = await import(join(WT, "src/lpVault/store.ts"));

const WRAPPER = "6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM";
const TOKEN = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const A = (s: string) => (s + "1".repeat(44)).slice(0, 44);
const le = (v: bigint, n: number) => { const o = new Uint8Array(n); for (let i = 0; i < n; i++) { o[i] = Number(v & 0xffn); v >>= 8n; } return o; };
const cat = (...p: Uint8Array[]) => { const o = new Uint8Array(p.reduce((s, x) => s + x.length, 0)); let k = 0; for (const x of p) { o.set(x, k); k += x.length; } return o; };

function pgUpsert(rows: any[]): { ok: boolean; err?: string } {
  const cols = Object.keys(rows[0]).map((c) => `"${c}"`).join(",");
  const sql = `\\set VERBOSITY verbose\nSET ROLE service_role;\nINSERT INTO public.lp_vault_events(${cols}) SELECT ${cols} FROM json_populate_recordset(NULL::public.lp_vault_events, '${JSON.stringify(rows).replace(/'/g, "''")}'::json) _ ON CONFLICT (signature,ix_index) DO NOTHING;\n`;
  const r = spawnSync(join(HERE, "q.sh"), ["-q", "-v", "ON_ERROR_STOP=1"], { input: sql, encoding: "utf8" });
  if (r.status === 0) return { ok: true };
  const m = /ERROR:\s+(\w+):\s+(.*)/.exec(r.stderr);
  return { ok: false, err: m ? `${m[1]} ${m[2]}` : r.stderr.trim() };
}

type Mut = (row: any) => any;
class PgBackedStore extends MemoryLpVaultStore {
  pgCalls: { sigs: string[]; ok: boolean; err?: string }[] = [];
  constructor(private readonly mutate: Mut) { super(); }
  async upsertEvents(network: string, events: readonly any[]): Promise<void> {
    if (events.length === 0) return;
    let rows: any[] = [];
    const fake = { from: () => ({ upsert: async (r: any[]) => { rows = r; return { error: null }; } }) };
    await new SupabaseLpVaultStore(fake as any).upsertEvents(network, events);
    rows = rows.map(this.mutate);
    const res = pgUpsert(rows);
    this.pgCalls.push({ sigs: rows.map((r) => r.signature), ok: res.ok, err: res.err });
    if (!res.ok) throw new Error(`lp_vault_events upsert: ${res.err}`);   // SupabaseLpVaultStore.upsertEvents :307
    await super.upsertEvents(network, events);
  }
}

function scenario(tag: string, domainOfBad: number, mutate: Mut) {
  const REG = A(`Reg${tag}`), MKT = A(`Mkt${tag}`), MINT = A(`Mint${tag}`), U = A(`User${tag}`);
  const ATA = A(`Ata${tag}`), SRC = A(`Src${tag}`), VT = A(`Vt${tag}`);
  const accts = [U, MKT, REG, MINT, ATA, SRC, VT, A("Ledger"), TOKEN, A("Sys"), A("Sib")];
  const spl = (t: number, a: string[], amt: bigint) => ({ programId: TOKEN, accounts: a, data: cat(new Uint8Array([t]), le(amt, 8)), stackHeight: 2 });
  const tx = (sig: string, slot: number, amt: bigint, dom: number) => ({
    signature: sig, slot, blockTime: 1_765_000_000, failed: false,
    instructions: [{ programId: WRAPPER, accounts: accts, data: cat(new Uint8Array([75]), le(amt, 16), le(BigInt(dom), 2)), stackHeight: 1,
      inner: [spl(3, [SRC, VT], amt), spl(7, [MINT, ATA], amt)] }],
  });
  const txs = [tx(`h${tag}1`, 100, 1_000_000n, 1), tx(`h${tag}2`, 101, 2_000_000n, domainOfBad), tx(`h${tag}3`, 102, 3_000_000n, 1)];
  const chain = {
    listRegistries: async () => [{ registry: REG, programId: WRAPPER, market: MKT, lpMint: MINT }],
    getSignatures: async (_a: string, o: { until?: string; before?: string }) => {
      let list = [...txs].reverse().map((t) => ({ signature: t.signature, slot: t.slot, failed: false }));
      if (o.until) list = list.slice(0, list.findIndex((s) => s.signature === o.until));
      if (o.before) list = list.slice(list.findIndex((s) => s.signature === o.before) + 1);
      return list;
    },
    getTransaction: async (sig: string) => txs.find((t) => t.signature === sig) ?? null,
    getClaim: async () => ({ heldShares: 6_000_000n, pendingShares: 0n, contextSlot: 200 }),
  };
  return { REG, chain, mutate };
}

const scenarios: [string, ReturnType<typeof scenario>][] = [
  ["control: all 3 rows valid", scenario("C", 1, (r) => r)],
  ["22003: decoder-reachable shape domain=40000 (u16 > smallint)", scenario("D", 40000, (r) => r)],
  ["23514 (synthetic): tx 2 row kind rewritten to 'junior_withdraw'", scenario("K", 1, (r) => (r.signature.endsWith("2") ? { ...r, kind: "junior_withdraw" } : r))],
  ["23514 (synthetic): tx 2 row collateral_atoms rewritten to '-1'", scenario("N", 1, (r) => (r.signature.endsWith("2") ? { ...r, collateral_atoms: "-1" } : r))],
];

const report: any[] = [];
for (const [name, s] of scenarios) {
  const store = new PgBackedStore(s.mutate);
  const idx = new LpVaultIndexer({ chain: s.chain as any, store, network: "devnet", programIds: [WRAPPER], reconcileIntervalMs: 1e12, discoveryIntervalMs: 1e12 });
  const ticks: any[] = [];
  for (let t = 1; t <= 4; t++) {
    let threw: string | null = null;
    try { await idx.tick(); } catch (e) { threw = String(e); }
    const pg = spawnSync(join(HERE, "q.sh"), ["-Atc", `select string_agg(signature, ',' order by signature) from lp_vault_events where registry='${s.REG}'`], { encoding: "utf8" }).stdout.trim();
    const pos = [...store.positions.values()][0];
    ticks.push({ tick: t, tickThrew: threw, cursor: (await store.loadCursor("devnet", s.REG)) ?? null, pgRows: pg || "(none)",
      pgCallsThisTick: store.pgCalls.splice(0).map((c) => `${c.sigs.join("+")}:${c.ok ? "ok" : c.err}`), position_lp_shares: pos?.lp_shares ?? null });
  }
  report.push({ scenario: name, ticks });
}
writeFileSync(join(OUT, "handling.json"), JSON.stringify(report, null, 1));
for (const r of report) { console.log(`\n## ${r.scenario}`); for (const t of r.ticks) console.log(JSON.stringify(t)); }
process.exit(0);
