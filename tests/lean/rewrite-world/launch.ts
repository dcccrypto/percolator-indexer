/**
 * The launch path on the REAL programs (Core, Launcher, OracleAdapter) with the REAL service beside it, on a local surfpool: how long until a
 * launched market is listed, and whether its oracle is found from the Launcher's record. Writes tests/lean/fixtures/rewrite-launch.json.
 * Test keys only. Needs the instruction builders of the SDK and add-on branches:
 *   SDK=<lean sdk dir>/src/core2/programs.ts LAUNCHER_CLIENT=<companions/client/launcher.ts> npx tsx tests/lean/rewrite-world/launch.ts <core elfs> <add-on elfs> [port]
 */
import { Connection, Keypair, PublicKey, SystemProgram, Transaction, TransactionInstruction } from "@solana/web3.js";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const [coreDir, addDir] = [process.argv[2], process.argv[3]].map((d) => path.resolve(d));
const port = Number(process.argv[4] ?? 18960), url = `http://127.0.0.1:${port}`;
const sdk = { ...(await import(process.env.SDK!)), ...(await import(process.env.SDK!.replace("programs.ts", "pda.ts"))) }, lc = await import(process.env.LAUNCHER_CLIENT!);
const root = path.join(path.dirname(new URL(import.meta.url).pathname), "..", "..", "..");
const kp = (n: string) => Keypair.fromSeed(createHash("sha256").update(`rewrite-launch/${n}`).digest());
const CORE = kp("core").publicKey, ADP = kp("adapter").publicKey, INS = kp("insurance").publicKey, LP = kp("launcher").publicKey;
const TOKEN = new PublicKey("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");
const LOADER2 = "BPFLoader2111111111111111111111111111111111", UPGRADEABLE = new PublicKey("BPFLoaderUpgradeab1e11111111111111111111111");
const GENESIS = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG";
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "rewrite-launch-"));
const flags = execFileSync(process.env.FEATURES ?? `${os.homedir()}/leanmig/e2e/live-features/surfpool-flags.sh`, ["devnet"]).toString().trim().split(/\s+/);
const validator = spawn(process.env.SURFPOOL ?? `${os.homedir()}/leanmig/tools/surfpool-1.10.0/surfpool`, ["start", "--no-tui", "--no-deploy", "--offline", "--no-studio", "-s", String(port + 3), "--tpu-quic-port", "0", "-p", String(port), "-w", String(port + 1), "-k", "/dev/null", "--log-level", "warn", "--genesis-hash", GENESIS, ...flags], { cwd: tmp, stdio: ["ignore", "ignore", "inherit"] });
const children = [validator];
process.on("exit", () => { for (const c of children) try { process.kill(c.pid!, "SIGTERM"); } catch { /* gone */ } fs.rmSync(tmp, { recursive: true, force: true }); });

const conn = new Connection(url, "confirmed");
const rpc = async (method: string, params: unknown[]) => {
  const j: any = await (await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) })).json();
  if (j.error) throw new Error(`${method}: ${j.error.message}`);
  return j.result;
};
for (let i = 0; ; i++) { try { await conn.getSlot(); break; } catch { if (i > 120) throw new Error("surfpool did not start"); await sleep(500); } }

const payer = kp("payer"), admin = kp("admin");
for (const k of [payer, admin]) await conn.confirmTransaction(await conn.requestAirdrop(k.publicKey, 1000e9));
const set = (key: PublicKey, data: Buffer, owner: string, executable = false) => rpc("surfnet_setAccount", [key.toBase58(), { data: data.toString("hex"), owner, executable, lamports: 20_000_000_000 }]);
const so = (dir: string, n: string) => fs.readFileSync(path.join(dir, `${n}.so`));
await set(CORE, so(coreDir, "percolator"), LOADER2, true);
await set(ADP, so(coreDir, "oracle_adapter"), LOADER2, true);
await set(INS, so(coreDir, "insurance_module"), LOADER2, true);
// the launcher checks its upgrade authority, so it is loaded as an upgradeable program
const programData = lc.deriveProgramData(LP) as PublicKey;
const u32 = (n: number) => { const b = Buffer.alloc(4); b.writeUInt32LE(n); return b; };
await set(programData, Buffer.concat([u32(3), Buffer.alloc(8), Buffer.from([1]), admin.publicKey.toBuffer(), so(addDir, "launcher")]), UPGRADEABLE.toBase58());
await set(LP, Buffer.concat([u32(2), programData.toBuffer()]), UPGRADEABLE.toBase58(), true);

async function send(ixs: TransactionInstruction[], signers: Keypair[] = []) {
  const all = [payer, ...signers.filter((s, i) => !s.publicKey.equals(payer.publicKey) && signers.indexOf(s) === i)];
  const signature = await conn.sendTransaction(new Transaction().add(...ixs), all, { preflightCommitment: "confirmed" });
  await conn.confirmTransaction(signature, "confirmed");
  return signature;
}
const create = async (key: Keypair, space: number, owner: PublicKey) => SystemProgram.createAccount({ fromPubkey: payer.publicKey, newAccountPubkey: key.publicKey, lamports: await conn.getMinimumBalanceForRentExemption(space), space, programId: owner });
const w = (pubkey: PublicKey, isSigner = false) => ({ pubkey, isSigner, isWritable: true });
const r = (pubkey: PublicKey, isSigner = false) => ({ pubkey, isSigner, isWritable: false });

const mint = kp("mint");
await send([await create(mint, 82, TOKEN), new TransactionInstruction({ programId: TOKEN, keys: [w(mint.publicKey)], data: Buffer.concat([Buffer.from([20, 6]), admin.publicKey.toBuffer(), Buffer.from([0])]) })], [mint]);
const dex = kp("dex");
const vault = PublicKey.findProgramAddressSync([Buffer.from("dvlt"), dex.publicKey.toBuffer()], CORE)[0];
await send([await create(dex, 80, CORE), new TransactionInstruction({ programId: CORE, keys: [w(dex.publicKey, true), w(payer.publicKey, true), r(mint.publicKey), w(vault), r(TOKEN), r(SystemProgram.programId)], data: Buffer.from([0, 0]) })], [dex]);
const cfg = kp("launcher/cfg"), registry = kp("launcher/registry");
await send([await create(cfg, lc.LAUNCHER_CFG_SIZE, LP), await create(registry, lc.FEED_REGISTRY_SIZE, LP), lc.initLauncher(LP, {
  cfg: cfg.publicKey, percolator: CORE, dex: dex.publicKey, protocolOwner: kp("protocol").publicKey, insuranceModule: INS, oracleAdapter: ADP, protocolBps: 1000n, bufferBps: 1000n, minTradeFeeBps: 1n,
  bufCooldown: 0n, bufDelay: 0n, feedOwners: [lc.PYTH_RECEIVER], authority: admin.publicKey, registry: registry.publicKey, pythPushProg: lc.PYTH_PUSH_PROGRAM,
})], [cfg, registry, admin]);

// ---- the service, started before the launch ----
const manifest = path.join(tmp, "manifest.json");
fs.writeFileSync(manifest, JSON.stringify({ schema: "percolator-lean-stack/1", network: "devnet", genesisHash: GENESIS, coreRules: "rewrite-v1", dex: dex.publicKey.toBase58(),
  programs: { percolator: { id: CORE.toBase58() }, oracle_adapter: { id: ADP.toBase58() }, insurance_module: { id: INS.toBase58() }, reward_module: { id: "NOT_DEPLOYED" }, launcher: { id: LP.toBase58() }, feed_relay: { id: "NOT_DEPLOYED" }, risk_controller: { id: "NOT_DEPLOYED" }, prop_amm: { id: "NOT_DEPLOYED" } } }));
const logFile = path.join(os.tmpdir(), "rewrite-launch-service.log");
const api = port + 7;
children.push(spawn(path.join(root, "node_modules/.bin/tsx"), [path.join(root, "src/lean/service.ts"), "--stack", manifest, "--db", path.join(tmp, "live.sqlite"), "--port", String(api)], { env: { ...process.env, NETWORK: "devnet", PROGRAM_ID: CORE.toBase58(), LEAN_RPC_URL: url, LEAN_RPC_FALLBACKS: "off" }, stdio: ["ignore", fs.openSync(logFile, "w"), "inherit"] }));
const get = async (p: string): Promise<any> => (await fetch(`http://127.0.0.1:${api}${p}`)).json();
for (let i = 0; ; i++) { try { const h = await get("/health"); if (h.backfilled && h.websocket === "up" && !h.behind) break; } catch { /* not yet */ } if (i > 150) throw new Error("service did not start"); await sleep(200); }
await sleep(3000);

// ---- launch ----
const market = kp("market"), record = kp("record"), adapterCfg = kp("adapter/cfg");
const [oracleAuth, oracleBump] = sdk.deriveOracleAuth(ADP, adapterCfg.publicKey);
const [splitPda, bump] = lc.deriveSplitPda(LP, record.publicKey);
const [bufPool, bufBump] = lc.deriveBufferPool(INS, market.publicKey, 0n, 0n);
const launch = await send([await create(market, 424, CORE), await create(record, lc.MARKET_RECORD_SIZE, LP), lc.launchMarket(LP, {
  cfg: cfg.publicKey, record: record.publicKey, creator: admin.publicKey, percolator: CORE, dex: dex.publicKey, market: market.publicKey, mint: mint.publicKey, oracleAuth, splitPda, bump, bufBump, oracleCfg: adapterCfg.publicKey, oracleBump,
  params: { imBps: 8000n, mmBps: 6500n, liqFeeBps: 50n, tradeFeeBps: 10n, maxMoveBps: 100n, maxOi: 1_000_000_000_000n, maxStaleness: 600n, minMm: 1n, bufferAuth: bufPool },
})], [market, record, admin]);
const confirmed = Date.now();
while (!(await get("/lean/markets?since=0")).markets.some((m: any) => m.slab_address === market.publicKey.toBase58())) { if (Date.now() - confirmed > 30_000) throw new Error("the market never appeared"); await sleep(100); }
const latencyMs = Date.now() - confirmed;

// ---- the oracle: a Pyth account, the adapter, three prices ----
const feed = kp("feed").publicKey, feedId = createHash("sha256").update("SOL/test").digest();
async function pyth(dollars: number) {
  const b = Buffer.alloc(134);
  b.writeBigUInt64LE(0xcdf47e9d6323f122n, 0);
  b[40] = 1;
  feedId.copy(b, 41);
  b.writeBigInt64LE(BigInt(dollars * 1e8), 73);
  b.writeBigUInt64LE(1000n, 81);
  b.writeInt32LE(-8, 89);
  const [slot, now] = [await conn.getSlot(), Math.floor((await conn.getBlockTime(await conn.getSlot("confirmed")) ?? Date.now() / 1000))];
  b.writeBigInt64LE(BigInt(now - 1), 93);
  b.writeBigInt64LE(BigInt(now - 2), 101);
  b.writeBigUInt64LE(BigInt(slot - 1), 125);
  await set(feed, b, lc.PYTH_RECEIVER.toBase58());
}
await pyth(150);
await send([await create(adapterCfg, 472, ADP),
  sdk.adapterInit(ADP, { cfg: adapterCfg.publicKey, percolator: CORE, market: market.publicKey, feed, feedType: 1, maxFeedAge: 60n, maxConfBps: 200n, fundingBpsPerStep: 0n, feedId })], [adapterCfg]);
for (const price of [150, 151, 149]) {
  await pyth(price);
  await sleep(900);
  await send(sdk.adapterRecordAndCrank(ADP, { cfg: adapterCfg.publicKey, market: market.publicKey, percolator: CORE, feed, feedType: 1 }));
  await sleep(900);
}
await sleep(32_000); // a safety sample

const stats = (await get("/lean/market-stats")).markets[market.publicKey.toBase58()];
const candles = (await get(`/lean/candles?market=${market.publicKey.toBase58()}&secs=60`)).candles;
console.log(JSON.stringify({ latencyMs, stats, candles, health: await get("/health") }, null, 1));
const bytes = async (k: PublicKey) => { const a = (await conn.getAccountInfo(k))!; return { data: a.data.toString("base64"), owner: a.owner.toBase58() }; };
fs.writeFileSync(path.join(root, "tests/lean/fixtures/rewrite-launch.json"), JSON.stringify({
  made: "tests/lean/rewrite-world/launch.ts",
  programs: { core: CORE.toBase58(), oracleAdapter: ADP.toBase58(), insurance: INS.toBase58(), launcher: LP.toBase58() }, dex: dex.publicKey.toBase58(), market: market.publicKey.toBase58(), record: record.publicKey.toBase58(), adapterCfg: adapterCfg.publicKey.toBase58(), feed: feed.toBase58(),
  launch: { signature: launch, response: await rpc("getTransaction", [launch, { encoding: "jsonParsed", maxSupportedTransactionVersion: 1, commitment: "confirmed" }]) },
  accounts: { [market.publicKey.toBase58()]: await bytes(market.publicKey), [record.publicKey.toBase58()]: await bytes(record.publicKey), [adapterCfg.publicKey.toBase58()]: await bytes(adapterCfg.publicKey), [feed.toBase58()]: await bytes(feed) },
}));
process.exit(0);
