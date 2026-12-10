/**
 * max_rows vs src/ reads at 9d8a905: REAL src functions -> shared getSupabase() -> proxy.mjs (request log)
 * -> REAL PostgREST 16.6 (PGRST_DB_MAX_ROWS=1000) -> scratch PG16 with all 26 repo migrations.
 * Each case: TRUNCATE, seed N rows with psql, call the real code path, record seen vs real count + what got written.
 * Env: MR_WT, MR_OUT, MR_PROXYLOG, MR_N (default 1500), SUPABASE_URL/KEY (run.sh). Fake local values only.
 */
import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync, existsSync, truncateSync } from "node:fs";

const WT = process.env.MR_WT!;
const H = new URL(".", import.meta.url).pathname;
const OUT = process.env.MR_OUT!;
const PLOG = process.env.MR_PROXYLOG!;
const N = Number(process.env.MR_N ?? "1500");

const sql = (s: string): string =>
  execFileSync(`${H}/psql.sh`, ["-c", s], { encoding: "utf8", env: { PATH: process.env.PATH ?? "", SLRC_D: process.env.SLRC_D ?? "", SLRC_PGPORT: process.env.SLRC_PGPORT ?? "", SLRC_DB: process.env.SLRC_DB ?? "" } }).trim();
const reqs = (): Array<{ method: string; path: string; status: number; rows: number | null; contentRange: string | null }> =>
  existsSync(PLOG) ? readFileSync(PLOG, "utf8").trim().split("\n").filter(Boolean).map((l) => JSON.parse(l)) : [];
const resetLog = () => { if (existsSync(PLOG)) truncateSync(PLOG, 0); };

const { StatsCollector } = await import(`${WT}/src/services/StatsCollector.ts`);
const marketRows = await import(`${WT}/src/db/marketRows.ts`);
const storedLegs = await import(`${WT}/src/db/storedLegs.ts`);
const itr = await import(`${WT}/src/db/insertTradeRow.ts`);
const lp = await import(`${WT}/src/lpVault/store.ts`);
const cleanup = await import(`${WT}/src/scripts/cleanup-corrupted-stats.ts`);
const shared = await import(`${WT}/node_modules/@percolatorct/shared/dist/index.js`);
const db = shared.getSupabase();

const SIG = "BigSig" + "1".repeat(82);
const TRADER = "Trader11111111111111111111111111111111111111";
const results: Array<Record<string, unknown>> = [];
// N distinct 44-char slab addresses
const slabSql = (g: string) => `'Slab' || lpad(${g}::text, 40, '0')`;

async function run(name: string, site: string, n: number, seed: () => void, fn: () => Promise<Record<string, unknown>>) {
  sql("TRUNCATE trades, trade_indexer_cursor, lp_vault_events, lp_vault_positions, market_stats, markets CASCADE");
  seed();
  resetLog();
  let r: Record<string, unknown>;
  try { r = await fn(); } catch (e) { r = { threw: e instanceof Error ? e.message : String(e) }; }
  const log = reqs();
  const row = { case: name, site, seeded: n, ...r, requests: log.length,
    pages: log.slice(0, 12).map((l) => `${l.method} ${l.status} rows=${l.rows} cr=${l.contentRange} ${l.path.slice(0, 90)}`) };
  results.push(row);
  process.stdout.write(JSON.stringify({ case: name, seeded: n, ...r, requests: log.length }) + "\n");
}

const seedMarkets = (n: number, extra = "") =>
  sql(`INSERT INTO markets (slab_address,mint_address,deployer,network${extra ? "," + extra.split("=")[0] : ""})
       SELECT ${slabSql("g")},'m','d','devnet'${extra ? "," + extra.split("=")[1] : ""} FROM generate_series(1,${n}) g`);

// ── U1 volume_24h_by_slab RPC (StatsCollector.syncVolumeForAllDBMarkets) ──
for (const n of [N, 900]) {
  await run(`U1 syncVolumeForAllDBMarkets, ${n} markets traded in 24h`, "src/services/StatsCollector.ts:592", n, () => {
    seedMarkets(n);
    // 2 fills of size 3 per market in the window -> real volume_24h 6, trade_count_24h 2
    sql(`INSERT INTO trades (slab_address,trader,side,size,price,fee,tx_signature,asset_index,leg_index,network,created_at)
         SELECT ${slabSql("g")},'${TRADER}','long',3,1,0,'sig'||g,0,l,'devnet',now()-interval '1 hour'
         FROM generate_series(1,${n}) g, generate_series(0,1) l`);
    // what the previous cycle left: stale values (e.g. yesterday's) on every market
    sql(`INSERT INTO market_stats (slab_address,volume_24h,trade_count_24h,network)
         SELECT ${slabSql("g")},999,77,'devnet' FROM generate_series(1,${n}) g`);
  }, async () => {
    const realRollupRows = Number(sql("SELECT count(*) FROM volume_24h_by_slab('devnet')"));
    const direct = await db.rpc("volume_24h_by_slab", { p_network: "devnet" });
    resetLog();
    const sc = new StatsCollector({ getMarkets: () => new Map() } as never);
    (sc as any)._running = true;
    await (sc as any).syncVolumeForAllDBMarkets();
    const fresh = Number(sql("SELECT count(*) FROM market_stats WHERE volume_24h=6 AND trade_count_24h=2"));
    const stale = Number(sql("SELECT count(*) FROM market_stats WHERE volume_24h=999 AND trade_count_24h=77"));
    const staleVolSum = sql("SELECT coalesce(sum(volume_24h),0) FROM market_stats WHERE volume_24h=999");
    const realSum = Number(sql("SELECT coalesce(sum(volume_24h),0) FROM volume_24h_by_slab('devnet')"));
    const storedSum = Number(sql("SELECT coalesce(sum(volume_24h),0) FROM market_stats"));
    return { realRollupRows, rpcRowsSeenByClient: direct.data?.length ?? null, rpcError: direct.error?.message ?? null,
      marketsUpdated: fresh, marketsLeftStale: stale, staleVolSum, realTotalVolume24h: realSum, storedTotalVolume24h: storedSum };
  });
}
// same, where the cut-off markets had NO previous market_stats row (new markets): they never get one
await run(`U1b syncVolumeForAllDBMarkets, ${N} markets, no prior market_stats`, "src/services/StatsCollector.ts:592", N, () => {
  seedMarkets(N);
  sql(`INSERT INTO trades (slab_address,trader,side,size,price,fee,tx_signature,asset_index,leg_index,network,created_at)
       SELECT ${slabSql("g")},'${TRADER}','long',3,1,0,'sig'||g,0,0,'devnet',now()-interval '1 hour' FROM generate_series(1,${N}) g`);
}, async () => {
  const sc = new StatsCollector({ getMarkets: () => new Map() } as never);
  (sc as any)._running = true;
  const seen: number[] = [];
  for (let i = 0; i < 3; i++) { await (sc as any).syncVolumeForAllDBMarkets(); seen.push(Number(sql("SELECT count(*) FROM market_stats"))); }
  return { realMarketsWithVolume: N, marketStatsRowsAfterCycle1to3: seen };
});

// ── U2 insertTradeRows upsert RETURNING (feeds "new trade" WS events) ──
await run(`U2 insertTradeRows upsert ... select(), ${N} new rows in one call`, "src/db/insertTradeRow.ts:219", N, () => seedMarkets(1), async () => {
  const slab = sql(`SELECT slab_address FROM markets LIMIT 1`);
  const rows = Array.from({ length: N }, (_, i) => ({ slab_address: slab, trader: TRADER, side: "long", size: "1", price: 1, fee: 0, tx_signature: SIG, asset_index: 0, leg_index: i }));
  const keys = await itr.insertTradeRows(rows);
  return { returnedKeys: keys.length, rowsInDb: Number(sql(`SELECT count(*) FROM trades WHERE tx_signature='${SIG}'`)) };
});

// ── paged reads: confirm complete at > max_rows ──
await run(`P1 getMarketRows, ${N} markets`, "src/db/marketRows.ts:76", N, () => seedMarkets(N), async () => {
  marketRows.resetMarketRowsCache();
  const rows = await marketRows.getMarketRows();
  return { returned: rows.length, distinct: new Set(rows.map((r: any) => r.slab_address)).size };
});
await run(`P2 fetchStoredLegsMany, 1 tx with ${N} legs`, "src/db/storedLegs.ts:65", N, () => {
  seedMarkets(1);
  sql(`INSERT INTO trades (slab_address,trader,side,size,price,fee,tx_signature,asset_index,leg_index,network,created_at)
       SELECT (SELECT slab_address FROM markets LIMIT 1),'${TRADER}','long',1,1,0,'${SIG}',0,g,'devnet',now() FROM generate_series(0,${N - 1}) g`);
}, async () => {
  const m = await storedLegs.fetchStoredLegsMany([SIG]);
  const one = await storedLegs.fetchStoredLegs(SIG);
  return { returnedMany: m?.get(SIG)?.length ?? null, returnedSingle: one?.length ?? null };
});
const REG = "Reg1111111111111111111111111111111111111111";
const lpSeed = (users: number, perUser: number) => () => {
  seedMarkets(1);
  sql(`INSERT INTO lp_vault_events (network,program_id,signature,ix_index,kind,registry,user_wallet,lp_mint,collateral_atoms,lp_amount,domain,slot,market_slab)
       SELECT 'devnet','Prog','s'||u||'_'||e,0,'deposit','${REG}','U'||lpad(u::text,43,'0'),'Mint','1000','10',0,e,(SELECT slab_address FROM markets LIMIT 1)
       FROM generate_series(1,${users}) u, generate_series(1,${perUser}) e`);
};
await run(`P3 lp loadEvents, 1 user with ${N} events`, "src/lpVault/store.ts:318", N, lpSeed(1, N), async () => {
  const s = new lp.SupabaseLpVaultStore(db);
  const ev = await s.loadEvents("devnet", REG, "U" + "1".padStart(43, "0"));
  return { returned: ev.length };
});
await run(`P4 lp loadEventsMany, 20 users x 100 events`, "src/lpVault/store.ts:423", 2000, lpSeed(20, 100), async () => {
  const s = new lp.SupabaseLpVaultStore(db);
  const pos = Array.from({ length: 20 }, (_, i) => ({ registry: REG, user_wallet: "U" + String(i + 1).padStart(43, "0") }));
  const fn = (s as any).loadEventsMany ?? (s as any).loadEventsForPositions;
  const names = Object.getOwnPropertyNames(Object.getPrototypeOf(s));
  if (!fn) return { methods: names };
  const out: Map<string, unknown[]> = await fn.call(s, "devnet", pos);
  return { returned: [...out.values()].reduce((a, l) => a + l.length, 0) };
});
await run(`P5 cleanup-corrupted-stats fetchAll, ${N} bad-decimal markets`, "src/scripts/cleanup-corrupted-stats.ts:38", N, () => seedMarkets(N, "decimals=99"), async () => {
  const log = console.log; const lines: string[] = []; console.log = (...a: unknown[]) => { lines.push(a.join(" ")); };
  try { await cleanup.main(); } catch (e) { lines.push("THREW " + (e instanceof Error ? e.message : String(e))); } finally { console.log = log; }
  return { found: lines.find((l) => l.includes("invalid decimals")), stillBad: Number(sql("SELECT count(*) FROM markets WHERE decimals=99")), last: lines.slice(-1)[0]?.slice(0, 160) };
});

writeFileSync(`${OUT}/results.json`, JSON.stringify(results, null, 2));
process.exit(0);
