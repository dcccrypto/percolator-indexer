// Real decoder + real SupabaseLpVaultStore row mapping -> rows the indexer would send to PostgREST.
//   LVEK_WT=<worktree> tsx capture.mts <outdir>
// 1) every recorded devnet LP tx (6kpg wrapper corpus, 213 live + reconcile txcache) through
//    web3 Connection.getTransaction (local one-shot RPC) -> normalizeRpcTransaction -> decodeLpVaultEvents
// 2) synthetic NormTx shapes at the extremes (u128 max ix amount, u64 max CPI amounts, missing CPIs, domain 65535,
//    unknown/other wrapper tags) through the same decoder
// 3) position rows: MemoryLpVaultStore + recomputePosition for every real user and the synthetic folds
import { readdirSync, readFileSync, writeFileSync, existsSync } from "node:fs";
import { join } from "node:path";
import { createServer } from "node:http";
import { createRequire } from "node:module";

const WT = process.env.LVEK_WT!;
const OUT = process.argv[2]!;
const req = createRequire(join(WT, "package.json"));
const web3 = req("@solana/web3.js");
const { normalizeRpcTransaction, decodeLpVaultEvents } = await import(join(WT, "src/lpVault/decoder.ts"));
const { SupabaseLpVaultStore, MemoryLpVaultStore, recomputePosition } = await import(join(WT, "src/lpVault/store.ts"));

const WRAPPER = "6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM";
const HOME = process.env.HOME!;
const DIRS = [
  join(HOME, "agent-worker/reports/IDX-DIFF-REPORT-LPVAULTDECODERDEVNET/live/tx"),
  join(HOME, "agent-worker/reports/idx-lp-reconcile-batch-vs-devnet/out/txcache"),
];

// capture the exact rows SupabaseLpVaultStore.upsertEvents hands to PostgREST
const captured: { table: string; rows: any[]; opts: any }[] = [];
const fakeDb = { from: (table: string) => ({ upsert: async (rows: any, opts: any) => { captured.push({ table, rows: Array.isArray(rows) ? rows : [rows], opts }); return { error: null }; } }) };
const supa = new SupabaseLpVaultStore(fakeDb as any);

const pending = new Map<string, any>();
const server = createServer((rq, rs) => {
  let b = ""; rq.on("data", (c) => (b += c)); rq.on("end", () => {
    const j = JSON.parse(b); rs.setHeader("content-type", "application/json");
    rs.end(JSON.stringify({ jsonrpc: "2.0", id: j.id, result: pending.get(j.params[0]) ?? null }));
  });
});
await new Promise<void>((r) => server.listen(0, "127.0.0.1", () => r()));
const conn = new web3.Connection(`http://127.0.0.1:${(server.address() as any).port}`, "confirmed");

const files = new Map<string, string>();
for (const d of DIRS) if (existsSync(d)) for (const f of readdirSync(d)) if (f.endsWith(".json")) files.set(f.slice(0, -5), join(d, f));

const real: any[] = [];
const tagCount: Record<string, number> = {};
let txs = 0, failedTxs = 0;
for (const [sig, f] of files) {
  const raw = JSON.parse(readFileSync(f, "utf8"));
  pending.set(sig, raw);
  const resp = await conn.getTransaction(sig, { maxSupportedTransactionVersion: 1, commitment: "confirmed" });
  pending.delete(sig);
  if (!resp) continue;
  txs++;
  const norm = normalizeRpcTransaction(sig, resp);
  if (norm.failed) failedTxs++;
  for (const top of norm.instructions) {
    if (top.programId === WRAPPER && top.data.length) tagCount[top.data[0]] = (tagCount[top.data[0]] ?? 0) + 1;
    for (const ix of top.inner) if (ix.programId === WRAPPER && ix.data.length) tagCount["cpi:" + ix.data[0]] = (tagCount["cpi:" + ix.data[0]] ?? 0) + 1;
  }
  for (const ev of decodeLpVaultEvents(norm, new Set([WRAPPER]))) real.push(ev);
}
server.close();

// ── synthetic shapes through the real decoder ───────────────────────────────
const TOKEN = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const U64MAX = (1n << 64n) - 1n, U128MAX = (1n << 128n) - 1n;
const le = (v: bigint, n: number) => { const o = new Uint8Array(n); for (let i = 0; i < n; i++) { o[i] = Number(v & 0xffn); v >>= 8n; } return o; };
const cat = (...p: Uint8Array[]) => { const o = new Uint8Array(p.reduce((s, x) => s + x.length, 0)); let k = 0; for (const x of p) { o.set(x, k); k += x.length; } return o; };
const A = (s: string) => (s + "1".repeat(44)).slice(0, 44);
const U = A("User"), MKT = A("Mkt"), REG = A("Reg"), MINT = A("Mint"), ATA = A("Ata"), SRC = A("Src"), VT = A("Vt"), ESC = A("Esc"), RED = A("Red"), DST = A("Dst");
const spl = (t: number, accts: string[], amt: bigint) => ({ programId: TOKEN, accounts: accts, data: cat(new Uint8Array([t]), le(amt, 8)), stackHeight: 2 });
const top = (data: Uint8Array, accounts: string[], inner: any[]) => ({ programId: WRAPPER, accounts, data, stackHeight: 1, inner });
const depAccts = [U, MKT, REG, MINT, ATA, SRC, VT, A("Ledger"), TOKEN, A("Sys"), A("Sib")];
const reqAccts = [U, REG, MINT, ATA, ESC, RED, TOKEN, A("Sys")];
const exeAccts = [A("Cranker"), MKT, REG, RED, MINT, ESC, VT, A("VAuth"), A("Ledger"), DST, TOKEN, A("Sib"), U];
const canAccts = [U, REG, RED, MINT, ATA, ESC, TOKEN];
const dep = (amt: bigint, dom: number, inner: any[]) => top(cat(new Uint8Array([75]), le(amt, 16), le(BigInt(dom), 2)), depAccts, inner);
const shapes: [string, any[]][] = [
  ["S01 deposit amt=u128max, no transfer CPI (moved=null), mint=u64max", [dep(U128MAX, 0, [spl(7, [MINT, ATA], U64MAX)])]],
  ["S02 deposit amt=u64max, transfer=u64max, mint=u64max (largest landable)", [dep(U64MAX, 1, [spl(3, [SRC, VT], U64MAX), spl(7, [MINT, ATA], U64MAX)])]],
  ["S03 deposit transfer!=amount -> lp_amount null", [dep(5n, 1, [spl(3, [SRC, VT], 4n), spl(7, [MINT, ATA], 5n)])]],
  ["S04 deposit amt=0, no CPIs", [dep(0n, 0, [])]],
  ["S05 deposit domain=32767", [dep(1n, 32767, [spl(3, [SRC, VT], 1n), spl(7, [MINT, ATA], 1n)])]],
  ["S06 deposit domain=32768 (u16 > smallint)", [dep(1n, 32768, [spl(3, [SRC, VT], 1n), spl(7, [MINT, ATA], 1n)])]],
  ["S07 deposit domain=65535", [dep(1n, 65535, [spl(3, [SRC, VT], 1n), spl(7, [MINT, ATA], 1n)])]],
  ["S08 request shares=u128max", [top(cat(new Uint8Array([76]), le(U128MAX, 16)), reqAccts, [spl(3, [ATA, ESC], U64MAX)])]],
  ["S09 request shares=0", [top(cat(new Uint8Array([76]), le(0n, 16)), reqAccts, [])]],
  ["S10 execute transfer=u64max burn=u64max", [top(cat(new Uint8Array([77]), le(0n, 2)), exeAccts, [spl(3, [VT, DST], U64MAX), spl(8, [ESC, MINT], U64MAX)])]],
  ["S11 execute no transfer/no burn (0, null)", [top(cat(new Uint8Array([77]), le(65535n, 2)), exeAccts, [])]],
  ["S12 cancel transfer=u64max", [top(new Uint8Array([81]), canAccts, [spl(3, [ESC, ATA], U64MAX)])]],
  ["S13 cancel no transfer (null)", [top(new Uint8Array([81]), canAccts, [])]],
  ["S14 deposit via CPI at top 255 / inner 999 (ix_index max)", [{ programId: A("Router"), accounts: [], data: new Uint8Array([1]), stackHeight: 1, inner: [] }]],
  ["S15 other wrapper LP-range tags 74,78,79,80,82..90 + 0..255 non-LP", []],
];
// S14: build a tx with 256 top-level ixs, wrapper deposit CPI at inner position 999 of top 255
{
  const tops: any[] = [];
  for (let i = 0; i < 256; i++) tops.push({ programId: A("Router"), accounts: [], data: new Uint8Array([1]), stackHeight: 1, inner: [] });
  const inner: any[] = [];
  for (let j = 0; j < 999; j++) inner.push({ programId: A("Noop"), accounts: [], data: new Uint8Array([0]), stackHeight: 2 });
  inner.push({ ...dep(7n, 2, []), stackHeight: 2 }, spl(3, [SRC, VT], 7n), spl(7, [MINT, ATA], 7n));
  inner[1000].stackHeight = 3; inner[1001].stackHeight = 3;
  tops[255].inner = inner;
  shapes[13] = [shapes[13][0], tops];
}
{
  const tops: any[] = [];
  for (let t = 0; t < 256; t++) if (![75, 76, 77, 81].includes(t)) tops.push(top(cat(new Uint8Array([t]), new Uint8Array(40)), exeAccts, [spl(3, [VT, DST], 9n), spl(8, [ESC, MINT], 9n)]));
  shapes[14] = [shapes[14][0], tops];
}
const synth: { shape: string; events: any[] }[] = [];
shapes.forEach(([name, ixs], k) => {
  const tx = { signature: `synth${String(k + 1).padStart(2, "0")}`, slot: 600_000_000 + k, blockTime: 1_765_000_000, failed: false, instructions: ixs };
  synth.push({ shape: name, events: decodeLpVaultEvents(tx, new Set([WRAPPER])) });
});

// ── rows exactly as SupabaseLpVaultStore.upsertEvents builds them (one upsert per tx, like syncRegistry) ──
const bySig = new Map<string, any[]>();
for (const e of real) (bySig.get(e.signature) ?? bySig.set(e.signature, []).get(e.signature)!).push(e);
const realBatches: any[] = [];
for (const [sig, evs] of bySig) { captured.length = 0; await supa.upsertEvents("devnet", evs); realBatches.push({ sig, rows: captured[0]!.rows, opts: captured[0]!.opts }); }
const synthBatches: any[] = [];
for (const s of synth) {
  captured.length = 0; await supa.upsertEvents("devnet", s.events);
  synthBatches.push({ shape: s.shape, events: s.events.length, rows: captured[0]?.rows ?? [], opts: captured[0]?.opts ?? null });
}

// ── position rows: real fold (MemoryLpVaultStore) -> SupabaseLpVaultStore.writePosition row ─────────────
async function positionsFor(events: any[], network = "devnet") {
  const mem = new MemoryLpVaultStore();
  await mem.upsertEvents(network, events);
  const users = new Map<string, any>();
  for (const e of events) users.set(`${e.registry}|${e.user}`, e);
  const out: any[] = [];
  for (const e of users.values()) {
    await recomputePosition(mem, network, e.registry, e.user, { marketSlab: e.market });
    const row = await mem.loadPosition(network, e.registry, e.user);
    captured.length = 0; await supa.writePosition(row); out.push(captured[0]!.rows[0]);
  }
  return out;
}
const realPositions = await positionsFor(real);
const ser = (rows: any[]) => rows.map((r) => Object.fromEntries(Object.entries(r).map(([k, v]) => [k, typeof v === "bigint" ? v.toString() : v])));
// position folds at the extremes
const mk = (sig: string, kind: string, coll: bigint, lp: bigint | null, slot: number) => ({ signature: sig, ixIndex: 0, slot, blockTime: null, kind, programId: WRAPPER, market: MKT, registry: REG, user: U, lpMint: MINT, collateralAtoms: coll, lpAmount: lp, domain: 0 });
const posShapes: [string, any[]][] = [
  ["P01 one deposit u128max/u64max", [mk("p1a", "deposit", U128MAX, U64MAX, 1)]],
  ["P02 2 deposits u128max (sum 2^129, 39 digits)", [mk("p2a", "deposit", U128MAX, U64MAX, 1), mk("p2b", "deposit", U128MAX, U64MAX, 2)]],
  ["P03 30 deposits u128max (sum > 10^40)", Array.from({ length: 30 }, (_, i) => mk(`p3${String(i).padStart(2, "0")}`, "deposit", U128MAX, 1n, i + 1))],
  ["P04 30 deposits u64max (largest landable each)", Array.from({ length: 30 }, (_, i) => mk(`p4${String(i).padStart(2, "0")}`, "deposit", U64MAX, U64MAX, i + 1))],
  ["P05 redeem at loss: realized negative", [mk("p5a", "deposit", 1000n, 1000n, 1), mk("p5b", "execute_redeem", 1n, 1000n, 2)]],
  ["P06 burned > indexed (transfer-in), realized = coll - basis", [mk("p6a", "deposit", U64MAX, 1n, 1), mk("p6b", "execute_redeem", 0n, U64MAX, 2)]],
  ["P07 request u128max then cancel", [mk("p7a", "deposit", 1n, 1n, 1), mk("p7b", "request_redeem", 0n, U128MAX, 2), mk("p7c", "cancel_redeem", 0n, 5n, 3)]],
];
const posSynth: any[] = [];
for (const [name, evs] of posShapes) posSynth.push({ shape: name, rows: ser(await positionsFor(evs.map((e) => ({ ...e, registry: `${REG.slice(0, 40)}${name.slice(1, 3)}00` })))) });

// stats for the report
const maxOf = (k: string) => real.reduce((m: bigint, e: any) => (e[k] !== null && e[k] > m ? e[k] : m), 0n);
const kinds: Record<string, number> = {};
for (const e of real) kinds[e.kind] = (kinds[e.kind] ?? 0) + 1;
writeFileSync(join(OUT, "rows.json"), JSON.stringify({
  corpus: { files: files.size, txs, failedTxs, wrapperTags: tagCount, events: real.length, kinds,
    maxCollateralAtoms: maxOf("collateralAtoms").toString(), maxLpAmount: maxOf("lpAmount").toString(),
    nullLpAmount: real.filter((e: any) => e.lpAmount === null).length,
    maxDomain: Math.max(...real.map((e: any) => e.domain ?? -1)), maxIxIndex: Math.max(...real.map((e: any) => e.ixIndex)) },
  realBatches, synthBatches, realPositions: ser(realPositions), posSynth,
}, null, 1));
console.log(JSON.stringify({ files: files.size, txs, events: real.length, kinds, tagCount, realBatches: realBatches.length, synth: synthBatches.map((s) => [s.shape.slice(0, 3), s.events]) }));
process.exit(0);
