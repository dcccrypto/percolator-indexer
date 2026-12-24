/**
 * Makes the fixture tests/lean/fixtures/rewrite-world.json: REAL transactions of the rewritten Core (and its PropAMM and insurance module) on a throwaway
 * local surfpool, each with its jsonParsed getTransaction answer and the bytes of the accounts it names before and after. Test keys only.
 *
 *   node tests/lean/rewrite-world/world.mjs <dir with percolator.so propamm.so insurance_module.so> [--port 18899]
 */
import { Connection, Keypair, PublicKey, SystemProgram, Transaction, TransactionInstruction } from "@solana/web3.js";
import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createHash } from "node:crypto";

const elfs = path.resolve(process.argv[2] ?? "");
const port = Number(process.argv[process.argv.indexOf("--port") + 1] || 0) || 18899;
const url = `http://127.0.0.1:${port}`;
const kp = (name) => Keypair.fromSeed(createHash("sha256").update(`rewrite-world/${name}`).digest());
const programs = { core: kp("core"), propAmm: kp("propamm"), insurance: kp("insurance") };
const CORE = programs.core.publicKey, AMM = programs.propAmm.publicKey, INS = programs.insurance.publicKey;
const TOKEN = new PublicKey("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");
const IXSYSVAR = new PublicKey("Sysvar1nstructions1111111111111111111111111");
const U = 1_000_000n;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const u64 = (v) => { const b = Buffer.alloc(8); b.writeBigUInt64LE(BigInt(v)); return b; };
const data = (...parts) => Buffer.concat(parts.map((p) => (typeof p === "number" ? Buffer.from([p]) : Buffer.from(p))));
const w = (pubkey, isSigner = false) => ({ pubkey, isSigner, isWritable: true });
const r = (pubkey, isSigner = false) => ({ pubkey, isSigner, isWritable: false });
const ix = (programId, keys, d) => new TransactionInstruction({ programId, keys, data: d });

// SBPF v3 programs: surfpool with the pinned devnet feature set (SURFPOOL = binary, FEATURES = surfpool-flags.sh)
const ledger = fs.mkdtempSync(path.join(os.tmpdir(), "rewrite-world-"));
const SURFPOOL = process.env.SURFPOOL ?? `${os.homedir()}/leanmig/tools/surfpool-1.10.0/surfpool`;
const FEATURES = process.env.FEATURES ?? `${os.homedir()}/leanmig/e2e/live-features/surfpool-flags.sh`;
const flags = execFileSync(FEATURES, ["devnet"]).toString().trim().split(/\s+/);
const validator = spawn(SURFPOOL, ["start", "--no-tui", "--no-deploy", "--offline", "--no-studio", "-s", String(port + 3), "--tpu-quic-port", "0", "-p", String(port), "-w", String(port + 1), "-k", "/dev/null", "--log-level", "warn", "--genesis-hash", "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG", ...flags], { cwd: ledger, stdio: ["ignore", "ignore", "inherit"] });
const stop = () => { try { process.kill(validator.pid, "SIGTERM"); } catch { /* gone */ } };
process.on("exit", () => { stop(); fs.rmSync(ledger, { recursive: true, force: true }); });

const conn = new Connection(url, "confirmed");
const rpc = async (method, params) => {
  const j = await (await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) })).json();
  if (j.error) throw new Error(`${method}: ${j.error.message}`);
  return j.result;
};
for (let i = 0; ; i++) {
  try { if ((await conn.getSlot()) >= 0) break; } catch { if (i > 120) throw new Error("validator did not start"); }
  await sleep(500);
}
for (const [id, name] of [[CORE, "percolator"], [AMM, "propamm"], [INS, "insurance_module"]]) {
  await rpc("surfnet_setAccount", [id.toBase58(), { data: fs.readFileSync(path.join(elfs, `${name}.so`)).toString("hex"), owner: "BPFLoader2111111111111111111111111111111111", executable: true, lamports: 10_000_000_000 }]);
}

const payer = kp("payer"), admin = kp("admin");
for (const k of [payer, admin]) await conn.confirmTransaction(await conn.requestAirdrop(k.publicKey, 1000e9));

const txs = [];
const accountsOf = async (keys) => {
  const res = await rpc("getMultipleAccounts", [keys, { encoding: "base64", commitment: "confirmed" }]);
  return res.value.map((a) => (a ? a.data[0] : null));
};
/** send, wait, and record: `label` names the step for the tests; unlabelled steps are set-up and only listed */
async function send(label, ixs, signers = []) {
  const keys = [...new Set(ixs.flatMap((i) => i.keys.map((k) => k.pubkey.toBase58())))];
  const pre = await accountsOf(keys);
  const tx = new Transaction().add(...ixs);
  const all = [payer, ...signers.filter((s, i) => s.publicKey.toBase58() !== payer.publicKey.toBase58() && signers.indexOf(s) === i)];
  const signature = await conn.sendTransaction(tx, all, { preflightCommitment: "confirmed" });
  await conn.confirmTransaction(signature, "confirmed");
  let response = null;
  for (let i = 0; !response && i < 40; i++) {
    response = await rpc("getTransaction", [signature, { encoding: "jsonParsed", maxSupportedTransactionVersion: 1, commitment: "confirmed" }]);
    if (!response) await sleep(250);
  }
  if (response.meta.err) throw new Error(`${label}: ${JSON.stringify(response.meta.err)}`);
  const post = await accountsOf(keys);
  const states = {};
  keys.forEach((k, i) => { if (pre[i] !== post[i] || (pre[i] && pre[i].length < 4000)) states[k] = { pre: pre[i], post: post[i] }; });
  txs.push({ label, signature, response, states });
  return signature;
}
const refused = (e) => /custom program error|Simulation failed|InvalidAccountData|InvalidArgument|insufficient/i.test(String(e.message ?? e));
const attempt = async (label, ixs, signers) => { try { await send(label, ixs, signers); return true; } catch (e) { if (!refused(e)) throw e; return String(e.message).split("\n").slice(0, 3).join(" "); } };
const must = async (label, ixs, signers) => { try { return await send(label, ixs, signers); } catch (e) { throw new Error(`step ${label}: ${e.message}`); } };

const create = async (key, space, owner) => SystemProgram.createAccount({ fromPubkey: payer.publicKey, newAccountPubkey: key.publicKey, lamports: await conn.getMinimumBalanceForRentExemption(space), space, programId: owner });

// ---- token ----
const mint = kp("mint");
await must("setup.mint", [await create(mint, 82, TOKEN), ix(TOKEN, [w(mint.publicKey)], data(20, 6, admin.publicKey.toBuffer(), 0))], [mint]);
async function tokenAccount(name, owner, amount) {
  const t = kp(`tok/${name}`);
  const ixs = [await create(t, 165, TOKEN), ix(TOKEN, [w(t.publicKey), r(mint.publicKey)], data(18, owner.toBuffer()))];
  if (amount > 0n) ixs.push(ix(TOKEN, [w(mint.publicKey), w(t.publicKey), r(admin.publicKey, true)], data(7, u64(amount))));
  await must(`setup.token.${name}`, ixs, amount > 0n ? [t, admin] : [t]);
  return t.publicKey;
}

// ---- Core ----
const dex = kp("dex");
const vault = PublicKey.findProgramAddressSync([Buffer.from("dvlt"), dex.publicKey.toBuffer()], CORE)[0];
await must("initDex", [await create(dex, 80, CORE), ix(CORE, [w(dex.publicKey, true), w(payer.publicKey, true), r(mint.publicKey), w(vault), r(TOKEN), r(SystemProgram.programId)], data(0, 0))], [dex]);

const NOBODY = PublicKey.default;
const markets = []; // ascending market number
async function createMarket(label, name, o) {
  const m = kp(`market/${name}`);
  const t = { imBps: 8000n, mmBps: 6500n, liqFeeBps: 50n, tradeFeeBps: 0n, maxMoveBps: 1000n, maxOi: 1_000_000n * U, maxStaleness: 5000n, minMm: 1n, fundingCfg: 0n, maxFrontBps: 0n, rewardRecipient: admin.publicKey, insuranceAuth: NOBODY, bufferAuth: NOBODY, rentTo: admin.publicKey, ...o };
  await must(label, [await create(m, 424, CORE), ix(CORE, [w(dex.publicKey), w(m.publicKey, true), r(mint.publicKey), r(admin.publicKey)], data(2,
    ...[t.imBps, t.mmBps, t.liqFeeBps, t.tradeFeeBps, t.maxMoveBps, t.maxOi, t.maxStaleness, t.minMm, t.fundingCfg, t.maxFrontBps].map(u64),
    ...[t.rewardRecipient, t.insuranceAuth, t.bufferAuth, t.rentTo].map((k) => k.toBuffer())))], [m]);
  markets.push(m.publicKey);
  return m.publicKey;
}
const bytes = async (key) => (await conn.getAccountInfo(key)).data;
const markOf = async (m) => (await bytes(m)).readBigUInt64LE(280);
const price = async (label, m, p) => must(label, [ix(CORE, [w(m), r(admin.publicKey, true)], data(4, u64(p), 0, u64(0)))], [admin]);

async function owner(name, money) {
  const k = kp(`owner/${name}`), pfl = kp(`portfolio/${name}`);
  await conn.confirmTransaction(await conn.requestAirdrop(k.publicKey, 10e9));
  const tok = await tokenAccount(name, k.publicKey, 1_000_000n * U);
  await must(`open.${name}`, [await create(pfl, 904, CORE), ix(CORE, [r(dex.publicKey), w(pfl.publicKey, true), r(k.publicKey, true)], data(5))], [pfl, k]);
  const o = { name, kp: k, pfl: pfl.publicKey, tok };
  if (money > 0n) await pay(`deposit.${name}`, 6, o.pfl, o.kp, o.tok, money);
  return o;
}
/** the markets a portfolio holds a place in, ascending */
async function marketsOf(pfl) {
  const d = await bytes(pfl);
  const held = [];
  for (let i = 0; i < 8; i++) { const o = 136 + 96 * i; if (d[o]) held.push(new PublicKey(d.subarray(o + 16, o + 48)).toBase58()); }
  return markets.filter((m) => held.includes(m.toBase58()));
}
async function pay(label, op, place, who, tok, amount) {
  const keys = [r(dex.publicKey), w(place), r(who.publicKey, true), w(tok), r(mint.publicKey), w(vault), r(TOKEN)];
  if (op === 7) keys.push(...(await marketsOf(place)).map((m) => r(m)));
  return must(label, [ix(CORE, keys, data(op, u64(amount)))], [who]);
}
const passed = async (a, b, extra) => { const held = [...(await marketsOf(a.pfl)), ...(await marketsOf(b.pfl)), ...extra].map((m) => m.toBase58()); return markets.filter((m) => held.includes(m.toBase58())); };
async function trade(label, buyer, seller, orders) {
  const ms = await passed(buyer, seller, orders.map((o) => o.market));
  const rows = ms.map((m) => { const o = orders.find((x) => x.market.equals(m)); return data(0, 0, u64(o?.qty ?? 0n), u64(o?.price ?? 0n)); });
  return must(label, [ix(CORE, [r(dex.publicKey), w(buyer.pfl), w(seller.pfl), r(buyer.kp.publicKey, true), r(seller.kp.publicKey, true), ...ms.map((m) => w(m))], data(11, ...rows))], [buyer.kp, seller.kp]);
}
const whole = async (op, pfl) => ix(CORE, [r(dex.publicKey), w(pfl), ...(await marketsOf(pfl)).map((m) => w(m))], data(op));
const refresh = async (label, o) => must(label, [await whole(10, o.pfl)], []);

// ---- LIVE=1: the real service beside the scenario ----
const live = process.env.LIVE ? { port: port + 7, db: path.join(ledger, "live.sqlite"), latency: {} } : null;
if (live) {
  const manifest = path.join(ledger, "manifest.json");
  fs.writeFileSync(manifest, JSON.stringify({ maker: { ctx: kp("ctx/maker").publicKey.toBase58() }, schema: "percolator-lean-stack/1", network: "devnet", genesisHash: "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG", coreRules: "rewrite-v1", dex: dex.publicKey.toBase58(),
    programs: { percolator: { id: CORE.toBase58() }, insurance_module: { id: INS.toBase58() }, reward_module: { id: "NOT_DEPLOYED" }, launcher: { id: "NOT_DEPLOYED" }, feed_relay: { id: "NOT_DEPLOYED" }, risk_controller: { id: "NOT_DEPLOYED" }, prop_amm: { id: AMM.toBase58() } } }));
  const root = path.join(path.dirname(new URL(import.meta.url).pathname), "..", "..", "..");
  const service = spawn(path.join(root, "node_modules", ".bin", "tsx"), [path.join(root, "src/lean/service.ts"), "--stack", manifest, "--db", live.db, "--port", String(live.port)], { env: { ...process.env, NETWORK: "devnet", PROGRAM_ID: CORE.toBase58(), LEAN_RPC_URL: url, LEAN_RPC_FALLBACKS: "off" }, stdio: ["ignore", fs.openSync(path.join(os.tmpdir(), "rewrite-live-service.log"), "w"), "inherit"] });
  process.on("exit", () => { try { process.kill(service.pid, "SIGTERM"); } catch { /* gone */ } });
  live.get = async (p) => (await fetch(`http://127.0.0.1:${live.port}${p}`)).json();
  for (let i = 0; ; i++) { try { const h = await live.get("/health"); if (h.backfilled && h.websocket === "up") break; } catch { /* not yet */ } if (i > 100) throw new Error("service did not start"); await sleep(200); }
  live.seen = async (label, market) => { const at = Date.now(); while (!(await live.get("/lean/markets")).markets.some((m) => m.slab_address === market.toBase58())) { if (Date.now() - at > 30_000) throw new Error(`${label} never appeared`); await sleep(100); } live.latency[label] = Date.now() - at; };
}

// ---- markets, prices, owners ----
const insPoolOf = (m, tag) => PublicKey.findProgramAddressSync([Buffer.from(tag), m.toBuffer(), u64(0), u64(0)], INS)[0];
const m1Key = kp("market/one").publicKey;
const m1 = await createMarket("createMarket.one", "one", { tradeFeeBps: 10n, insuranceAuth: insPoolOf(m1Key, "insp"), bufferAuth: admin.publicKey });
const m2 = await createMarket("createMarket.two", "two", { maxStaleness: 150n, insuranceAuth: admin.publicKey });
if (live) await live.seen("one", m1);
await sleep(800);
await price("price.one", m1, 100n * U);
await price("price.two", m2, 100n * U);

const alice = await owner("alice", 90n * U), bob = await owner("bob", 5_000n * U), maker = await owner("maker", 20_000n * U);
const carol = await owner("carol", 82n * U), dave = await owner("dave", 3_000n * U), erin = await owner("erin", 1_000n * U), idle = await owner("idle", 0n);
await pay("withdraw.erin", 7, erin.pfl, erin.kp, erin.tok, 100n * U);
const adminTok = await tokenAccount("admin", admin.publicKey, 10_000n * U);
await pay("insuranceDeposit", 8, m2, admin, adminTok, 50n * U);
await must("insuranceWithdraw", [ix(CORE, [r(dex.publicKey), w(m2), r(admin.publicKey, true), w(adminTok), r(mint.publicKey), w(vault), r(TOKEN)], data(9, u64(50n * U)))], [admin]);
await pay("bufferDeposit", 24, m1, admin, adminTok, 30n * U);
await must("bufferWithdraw", [ix(CORE, [r(dex.publicKey), w(m1), r(admin.publicKey, true), w(adminTok), r(mint.publicKey), w(vault), r(TOKEN)], data(25, u64(10n * U)))], [admin]);

// ---- insurance module: a pool on market one, a deposit and a queued exit ----
const pool = insPoolOf(m1, "insp");
await must("ins.initPool", [ix(INS, [w(pool), w(payer.publicKey, true), r(m1), r(dex.publicKey), r(mint.publicKey), r(CORE), r(SystemProgram.programId)], data(0, u64(0), u64(0)))], []);
const holder = kp("owner/holder"), receipt = kp("receipt/holder");
await conn.confirmTransaction(await conn.requestAirdrop(holder.publicKey, 10e9));
const holderTok = await tokenAccount("holder", holder.publicKey, 500n * U);
await must("ins.deposit", [await create(receipt, 128, INS), ix(INS, [w(pool), w(receipt.publicKey, true), r(holder.publicKey, true), w(dex.publicKey), w(m1), w(holderTok), r(mint.publicKey), w(vault), r(TOKEN), r(CORE)], data(1, u64(100n * U), u64(0)))], [receipt, holder]);

// ---- Op 11: at the mark, at a price, in two markets ----
await trade("trade.atMark", alice, bob, [{ market: m1, qty: 1n * U }]);
await trade("trade.twoMarkets", dave, bob, [{ market: m1, qty: 2n * U, price: 101n * U }, { market: m2, qty: 3n * U, price: 100n * U }]);
await trade("trade.carol", carol, bob, [{ market: m1, qty: 1n * U, price: 100n * U }]);

// ---- Op 23: PropAMM ----
const ctx = kp("ctx/maker");
const marketNumber = async (m) => (await bytes(m)).readBigUInt64LE(8);
const ammData = async (op, halfSpread) => {
  const d = Buffer.alloc(op === 0 ? 92 : 28);
  d[0] = op; d[1] = 0; d[2] = op === 0 ? 2 : 0;
  u64(halfSpread).copy(d, 4); u64(10n).copy(d, 12); u64(20n * U).copy(d, 20);
  if (op === 0) { u64(await marketNumber(m1)).copy(d, 28); u64(await marketNumber(m2)).copy(d, 36); }
  return d;
};
await must("amm.init", [await create(ctx, 272, AMM), ix(AMM, [w(ctx.publicKey, true), r(maker.kp.publicKey, true)], await ammData(0, 50n))], [ctx, maker.kp]);
await must("setMatcher", [ix(CORE, [w(maker.pfl), r(maker.kp.publicKey, true), r(ctx.publicKey)], data(22))], [maker.kp]);
async function fill(label, taker, asks) {
  const ms = await passed(taker, maker, asks.map((a) => a.market));
  const rows = ms.map((m) => { const a = asks.find((x) => x.market.equals(m)); return data(0, a ? (a.buys ? 1 : 0) : 0, u64(a?.qty ?? 0n), u64(a ? (a.buys ? 1000n * U : 1n) : 0n)); });
  return must(label, [ix(CORE, [r(dex.publicKey), w(taker.pfl), r(taker.kp.publicKey, true), w(maker.pfl), r(AMM), w(ctx.publicKey), r(IXSYSVAR), ...ms.map((m) => w(m))], data(23, ...rows))], [taker.kp]);
}
await fill("matcher.buy", erin, [{ market: m1, qty: 2n * U, buys: true }]);
await price("price.two.fresh", m2, 100n * U);
await fill("matcher.bothSides", erin, [{ market: m1, qty: 1n * U, buys: false }, { market: m2, qty: 4n * U, buys: true }]);
await must("amm.update", [ix(AMM, [w(ctx.publicKey), r(maker.kp.publicKey, true)], await ammData(1, 80n))], [maker.kp]);
await fill("matcher.afterUpdate", erin, [{ market: m1, qty: 1n * U, buys: false }]);

// ---- funding: a third market where longs pay at every crank ----
const m3 = await createMarket("createMarket.three", "three", { fundingCfg: 100n << 32n });
if (live) await live.seen("three", m3);
await sleep(800);
await price("price.three", m3, 100n * U);
const frank = await owner("frank", 2_000n * U), gina = await owner("gina", 2_000n * U);
await trade("trade.three", frank, gina, [{ market: m3, qty: 5n * U, price: 100n * U }]);
const FUNDING = 400_000n;
for (let i = 0; i < 10; i++) { await sleep(900); await must(`fund.${i}`, [ix(CORE, [w(m3), r(admin.publicKey, true)], data(4, u64(100n * U), 0, u64(FUNDING)))], [admin]); }

// ---- takeover: the price falls until alice can be taken over (by dave) ----
let n = 0;
async function fall(m, step = 1000n) { const old = await markOf(m); await sleep(500); await price(`price.fall${n++}`, m, old - (old * (step / 2n)) / 10_000n); }
let taken = false;
for (let i = 0; i < 40 && !taken; i++) {
  await fall(m1);
  if (i % 8 === 4) await price(`price.two.keep${i}`, m2, 100n * U); // market two must stay fresh for dave's refresh
  await attempt(`refresh.alice.${i}`, [await whole(10, alice.pfl)], []);
  await attempt(`refresh.dave.${i}`, [await whole(10, dave.pfl)], []);
  const ms = await passed(alice, dave, []);
  const res = await attempt("takeover", [ix(CORE, [r(dex.publicKey), w(alice.pfl), w(dave.pfl), r(dave.kp.publicKey, true), ...ms.map((m) => w(m))], data(15, ...ms.map((m) => u64(m.equals(m1) ? (1n << 64n) - 1n : 0n))))], [dave.kp]);
  taken = res === true;
  if (!taken && i % 5 === 0) console.error("takeover not yet:", res);
}
if (!taken) throw new Error("no takeover");

// ---- Op 12: further, until carol is broke ----
let broke = false;
for (let i = 0; i < 80 && !broke; i++) {
  await fall(m1);
  const res = await attempt("liquidate", [await whole(12, carol.pfl)], []);
  broke = res === true;
}
if (!broke) throw new Error("no liquidation");

// ---- market two winds down, is resolved, paid and closed ----
await sleep(500);
await price("price.two.up", m2, 108n * U);
await sleep(155 * 450);
await must("windDown", [ix(CORE, [w(m2)], data(14))], []);
const holders = [dave, bob, erin, maker];
for (const o of holders) await attempt(`refresh.windDown.${o.name}`, [await whole(10, o.pfl)], []);
for (const o of holders) if ((await marketsOf(o.pfl)).some((m) => m.equals(m2))) {
  const res = await attempt(`clear.${o.name}`, [ix(CORE, [w(m2), w(o.pfl)], data(13))], []);
  if (res !== true) console.error("clear", o.name, res);
}
const resolved = await attempt("resolve", [ix(CORE, [w(m2)], data(16))], []);
if (resolved !== true) console.error("resolve", resolved);
for (const o of holders) {
  const d = await bytes(o.pfl);
  for (let i = 0; i < 8; i++) {
    const at = 136 + 96 * i;
    if (d[at] && new PublicKey(d.subarray(at + 16, at + 48)).equals(m2)) await attempt(`claim.${o.name}`, [ix(CORE, [w(m2), w(o.pfl)], data(17, i))], []);
  }
}
const closed = await attempt("closeMarket", [ix(CORE, [w(m2), w(admin.publicKey)], data(26))], []);
if (closed !== true) console.error("closeMarket", closed);

// ---- the rest ----
await must("claimReward", [ix(CORE, [r(dex.publicKey), w(m1), r(admin.publicKey, true), r(mint.publicKey), w(vault), w(adminTok), r(TOKEN)], data(21, u64(0)))], [admin]);
await must("unsetMatcher", [ix(CORE, [w(maker.pfl), r(maker.kp.publicKey, true), r(SystemProgram.programId)], data(22))], [maker.kp]);
await must("closePortfolio", [ix(CORE, [w(idle.pfl), w(idle.kp.publicKey, true)], data(19))], [idle.kp]);

if (live) {
  await sleep(65_000); // one safety pass and two safety samples
  const stats = await live.get("/lean/market-stats");
  console.log(JSON.stringify({ latencyMs: live.latency, health: await live.get("/health"), stats,
    trades: (await live.get("/lean/trades?limit=100")).trades.map((t) => [t.side, t.size, t.price, t.is_liquidation]),
    unresolved: (await live.get("/lean/events?kind=unresolved_fill&limit=50")).events.map((e) => [e.detail.op, e.detail.reason, e.slot]),
    liquidations: (await live.get("/lean/events?kind=liquidation&limit=10")).events.map((e) => [e.detail.mode, e.amount, e.detail.mark_price_e6]),
    candlesOne: await live.get(`/lean/candles?market=${m1.toBase58()}&secs=60`) }, null, 1));
  process.exit(0); // the fixture is not rewritten by a live run
}

const owners = Object.fromEntries([alice, bob, maker, carol, dave, erin, idle, frank, gina].map((o) => [o.name, { wallet: o.kp.publicKey.toBase58(), portfolio: o.pfl.toBase58(), token: o.tok.toBase58() }]));
const out = {
  made: "tests/lean/rewrite-world/world.mjs",
  elfSha256: Object.fromEntries(["percolator", "propamm", "insurance_module"].map((n) => [n, createHash("sha256").update(fs.readFileSync(path.join(elfs, `${n}.so`))).digest("hex")])),
  programs: { core: CORE.toBase58(), propAmm: AMM.toBase58(), insurance: INS.toBase58() },
  dex: dex.publicKey.toBase58(), mint: mint.publicKey.toBase58(), admin: admin.publicKey.toBase58(), markets: { one: m1.toBase58(), two: m2.toBase58() }, matcherCtx: ctx.publicKey.toBase58(), owners,
  txs: txs.filter((t) => !t.label.startsWith("setup.")),
};
const dest = path.join(path.dirname(new URL(import.meta.url).pathname), "..", "fixtures", "rewrite-world.json");
fs.writeFileSync(dest, JSON.stringify(out));
console.error(`wrote ${out.txs.length} transactions to ${dest} (${fs.statSync(dest).size} bytes)`);
console.error(out.txs.map((t) => t.label).join(" "));
stop();
process.exit(0);
