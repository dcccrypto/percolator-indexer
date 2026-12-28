/**
 * Random lives of a database, against one sentence: a close of a seat is never wrong, never there twice, and what is not known of it is told.
 * The file begins before, in the middle of or after the history, with new processes in between. The node lists late, leaves a transaction out for a while, repeats one, does not answer,
 * never answers for one (given up on), and shows portfolios and markets of a slot long gone or none at all. Core's side: a broke close cuts the other side by a random share, down to nothing.
 * The log is the validator's (10,000 bytes, a line that does not fit is dropped, a later shorter one stays), and a stranger fills it before a CloseUnder and writes lines like the controller's behind it.
 * Known must be: the size of a broke close whose line stands before the cut; the 24 h volume and count, which are those of the trades, whatever is not known of the closes.
 * LIVES / SEED in the environment: more of them, from another seed; LIVES_LOG: a file for the counts.
 */
import { appendFileSync, readFileSync } from "node:fs";
import { Keypair, PublicKey } from "@solana/web3.js";
import { describe, expect, it } from "vitest";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { MAGIC, RwLegOff, RwMktOff, RwPflOff, SIDE } from "../../src/lean/layout.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";

process.env.NETWORK ??= "devnet";
const F = JSON.parse(readFileSync(new URL("./fixtures/fastfill-devnet.json", import.meta.url), "utf8"));
process.env.PROGRAM_ID ??= F.core;
const LAUNCHER = Keypair.generate().publicKey.toBase58(), STRANGER = Keypair.generate().publicKey.toBase58();
const programs = programsFromJson({ core: F.core, riskController: F.riskController, launcher: LAUNCHER, dex: F.dex, coreRules: "rewrite-v1" });
const [CFG, , , MARKET, LP, PDA] = leanTxFromParsed(F.buy.signature, structuredClone(F.buy.response)).instructions.find((i) => i.programId === F.riskController)!.accounts;
const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const b58 = (b: Uint8Array): string => { let n = 0n, o = ""; for (const x of b) n = n * 256n + BigInt(x); for (; n > 0n; n /= 58n) o = B58[Number(n % 58n)] + o; for (const x of b) { if (x) break; o = "1" + o; } return o; };
const key = () => Keypair.generate().publicKey.toBase58();
type Ix = { programId: string; accounts: string[]; data: string; stackHeight: number };
const ix = (programId: string, accounts: string[], data: ArrayLike<number>, stackHeight = 2): Ix => ({ programId, accounts, data: b58(Uint8Array.from(data)), stackHeight });
const abs = (x: bigint) => (x < 0n ? -x : x);
interface Seat { wallet: string; seat: string; pfl: string; pos: bigint }
/** what really happened: one closed position. `cut`: its line is not in the log before the cut; `seen` = it must have a row */
interface Close { sig: string; s: Seat; size: bigint; side: "long" | "short"; how: "thin" | "broke" | "direct" | "takeover"; cut: boolean; seen: boolean }
interface Tx { sig: string; slot: number; listed: boolean; response: any }

/** mulberry32 */
const dice = (seed: number) => { let z = Math.imul(seed, 2654435761) >>> 0; return () => { z = (z + 0x6d2b79f5) >>> 0; let t = z; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; };

async function life(seed: number, honest: boolean) {
  const rnd = dice(seed), R = (n: number) => Math.floor(rnd() * n), T0 = 1_798_000_000_000, S0 = 500_000_000;
  let slot = S0, n = 0, trades = 0, sold = 0n, unread = false;
  const seats: Seat[] = Array.from({ length: 5 }, () => { const wallet = key(); return { wallet, seat: PublicKey.findProgramAddressSync([Buffer.from("seat"), new PublicKey(CFG).toBytes(), new PublicKey(wallet).toBytes()], new PublicKey(F.riskController))[0].toBase58(), pfl: key(), pos: 0n }; });
  const txs: Tx[] = [], truth: Close[] = [], past: Map<string, bigint>[] = [];
  const now = () => T0 + (slot - S0) * 240 + 500;

  // ---------------------------------------------------------------- the chain
  const land = (calls: { top: Ix; inner?: Ix[] }[], logs: string[], o: { listed?: boolean; launcher?: boolean } = {}): string => {
    if (rnd() < 0.85) slot += 1 + R(4); // else in the slot of the one before
    const sig = `t${seed}x${++n}`, top = calls.map((c) => ({ ...c.top, stackHeight: 1 })), keys = [...new Set([key(), ...(o.launcher ? [LAUNCHER] : []), ...top.flatMap((i) => [i.programId, ...i.accounts]), ...calls.flatMap((c) => (c.inner ?? []).flatMap((i) => [i.programId, ...i.accounts]))])];
    txs.push({ sig, slot, listed: o.listed !== false, response: { slot, blockTime: Math.floor((T0 + (slot - S0) * 240) / 1000), transaction: { signatures: [sig], message: { accountKeys: keys.map((pubkey) => ({ pubkey })), instructions: top } }, meta: { err: null, logMessages: logs, innerInstructions: calls.map((c, index) => ({ index, instructions: c.inner ?? [] })).filter((x) => x.instructions.length) } } });
    return sig;
  };
  /** the validator's log (Agave LogCollector) */
  const validator = (lines: string[]) => { let used = 0, cut = false; return lines.flatMap((x) => { if (used + x.length < 10_000) { used += x.length; return [x]; } if (cut) return []; cut = true; return ["Log truncated"]; }); };
  const rcLogs = (inner: Ix[], lines: (string | null)[] = []) => [`Program ${F.riskController} invoke [1]`, ...inner.flatMap((_, i) => [`Program ${F.core} invoke [2]`, `Program ${F.core} success`, ...(lines[i] ? [lines[i]!] : [])]), `Program ${F.riskController} success`];
  const core11 = (buyer: [string, string], seller: [string, string], q: bigint, px = 60_000_000n) => { const d = Buffer.alloc(19); d[0] = 11; d.writeBigUInt64LE(q, 3); d.writeBigUInt64LE(px, 11); return ix(F.core, [F.dex, buyer[0], seller[0], buyer[1], seller[1], MARKET], d); };
  const vsPool = (s: Seat, buys: boolean, q: bigint, px?: bigint) => (buys ? core11([s.pfl, s.seat], [LP, PDA], q, px) : core11([LP, PDA], [s.pfl, s.seat], q, px));
  /** a broke close cuts every position of the other side by one share */
  const cutOther = (gone: bigint) => { const f = BigInt([1000, 900, 500, 10, 0][R(5)]); for (const s of seats) if (s.pos !== 0n && s.pos > 0n !== gone > 0n) s.pos = (s.pos * f) / 1000n; };
  const over = (op: number, who: Seat[]) => ix(F.riskController, [CFG, F.core, F.dex, MARKET, LP, PDA, "relay", "source", ...who.flatMap((s) => [s.pfl, s.seat, "rec"])], [op]);
  const first8 = (x: Seat) => Buffer.from(new PublicKey(x.pfl).toBytes()).readBigUInt64LE(0).toString(16);
  const step = () => {
    const k = rnd(), s = seats[R(5)], held = seats.filter((x) => x.pos !== 0n), launcher = rnd() < 0.15;
    if (k < 0.5) { // a trade, or a close that the wallet asked for; one in 25 cannot be read
      // one in three turns the position into one of the same size on the other side
      const turn = s.pos !== 0n && rnd() < 0.33, buys = turn ? s.pos < 0n : rnd() < 0.5, q = turn ? 2n * abs(s.pos) : BigInt(1 + R(900)), bad = rnd() < 0.04, d = Buffer.alloc(24); d[0] = 1; d[1] = buys ? 1 : 0; d.writeBigUInt64LE(q, 8); d.writeBigUInt64LE(60_000_000n, 16);
      const inner = [vsPool(s, buys, q, bad ? 0n : undefined)], top = rnd() < 0.7 || bad ? ix(F.riskController, [CFG, F.core, F.dex, MARKET, LP, PDA, s.pfl, s.seat, "rec", "sys"], d) : ix(F.riskController, [CFG, F.core, F.dex, MARKET, LP, PDA, s.pfl, s.seat, "rec", "relay", "price"], [16]);
      land([{ top, inner }], rcLogs(inner), { launcher }); s.pos += buys ? q : -q; if (bad) unread = true; else { trades++; sold += q * 60n; }
    } else if (k < 0.8 && held.length) { // CloseUnder
      const who = held.sort(() => rnd() - 0.5).slice(0, 1 + R(4)), inner: Ix[] = [], lines: (string | null)[] = [], t: Omit<Close, "sig">[] = [];
      for (const x of who) {
        if (x.pos === 0n) continue; // cut to nothing by the one before
        const q = abs(x.pos), side = x.pos > 0n ? "long" as const : "short" as const, broke = rnd() < 0.6;
        inner.push(broke ? ix(F.core, [F.dex, x.pfl, MARKET], [12]) : vsPool(x, x.pos < 0n, q));
        lines.push(`Program log: 0xac, 0x${broke ? 2 : 1}, 0x0, 0x${q.toString(16)}, 0x${first8(x)}`);
        t.push({ s: x, size: q, side, how: broke ? "broke" : "thin", cut: false, seen: true }); if (!broke) { trades++; sold += q * 60n; }
        const was = x.pos; x.pos = 0n; if (broke) cutOther(was);
      }
      const mine = (...text: string[]) => [`Program ${STRANGER} invoke [1]`, ...text, `Program ${STRANGER} success`], logs = rcLogs(inner, lines), hers = { top: ix(STRANGER, [CFG], [1]) }; let all = logs, calls: Parameters<typeof land>[0] = [{ top: over(22, who), inner }];
      if (rnd() < 0.4) { // a stranger's calls before and behind: the log is full at a random place, then lines of the controller's form, each a little shorter than the real one
        const room = R(logs.join("").length + 300), forged = who.flatMap((x) => [1n, 15n, 255n].map((q) => `Program log: 0xac, 0x2, 0x0, 0x${q.toString(16)}, 0x${first8(x)}`)).sort(() => rnd() - 0.5);
        all = validator([...mine(`Program log: ${"x".repeat(10_000 - 13 - room - mine().join("").length)}`), ...logs, ...mine(...forged)]); calls = [hers, ...calls, hers];
      }
      const end = all.indexOf("Log truncated"), before = end < 0 ? all : all.slice(0, end), sig = land(calls, all, { launcher });
      truth.push(...t.map((x) => ({ ...x, sig, cut: !before.includes(lines[inner.findIndex((y) => y.accounts.includes(x.s.pfl))]!) })));
    } else if (k < 0.86 && held.length) { // somebody's own Core Op 12, one in four over two markets
      const x = held[R(held.length)], two = rnd() < 0.25, was = x.pos, sig = land([{ top: ix(F.core, [F.dex, x.pfl, MARKET, ...(two ? [LP] : [])], [12]) }], [`Program ${F.core} invoke [1]`, `Program ${F.core} success`], { launcher });
      truth.push({ sig, s: x, size: abs(was), side: was > 0n ? "long" : "short", how: "direct", cut: false, seen: false }); x.pos = 0n; cutOther(was);
    } else if (k < 0.93 && held.length > 1) { // a takeover by another of them: Core gives less than was asked for
      const [x, y] = held, d = Buffer.alloc(9), all = abs(x.pos), q = 1n + BigInt(R(Number(all))); if (x.pos > 0n !== y.pos > 0n) return; d[0] = 15; d.writeBigUInt64LE(all, 1);
      const sig = land([{ top: ix(F.core, [F.dex, x.pfl, y.pfl, y.seat, MARKET], d) }], [`Program ${F.core} invoke [1]`, `Program ${F.core} success`], { launcher });
      truth.push({ sig, s: x, size: q, side: x.pos > 0n ? "long" : "short", how: "takeover", cut: false, seen: false }); const m = x.pos > 0n ? q : -q; x.pos -= m; y.pos += m;
    } else if (s.pos !== 0n) { // two seats against each other (op 23): the short one has the row
      const y = seats.find((o) => o.pos !== 0n && o.pos > 0n !== s.pos > 0n); if (!y) return; const [long, short] = s.pos > 0n ? [s, y] : [y, s], q = abs(long.pos) < abs(short.pos) ? abs(long.pos) : abs(short.pos);
      const inner = [core11([short.pfl, short.seat], [long.pfl, long.seat], q)]; land([{ top: over(23, [long, short]), inner }], rcLogs(inner)); long.pos -= q; short.pos += q; trades++; sold += q * 60n;
    }
  };

  // ---------------------------------------------------------------- the node
  const dead = !honest && rnd() < 0.08 ? `t${seed}x${1 + R(20)}` : ""; let hidden = "", behind = 0, left = false;
  const bytes = (b: Uint8Array) => ({ owner: F.core, data: [Buffer.from(b).toString("base64"), "base64"] });
  const rpc: RpcCall = async (method, params) => {
    if (!honest && rnd() < 0.05) throw new Error("no answer");
    if (method === "getSignaturesForAddress") {
      const [who, o = {}] = params as [string, { limit?: number; before?: string }];
      let l = txs.slice(0, txs.length - behind).filter((t) => t.sig !== hidden && t.response.transaction.message.accountKeys.some((k: any) => k.pubkey === who)).reverse();
      if (o.before) l = l.slice(l.findIndex((t) => t.sig === o.before) + 1);
      if (!honest && l.length && rnd() < 0.1) l = [l[0], ...l]; // says one twice
      return l.slice(0, o.limit ?? 1000).map((t) => ({ signature: t.sig, slot: t.slot, err: null }));
    }
    if (method === "getTransaction") {
      if (params[0] === dead || (!honest && rnd() < 0.03)) return null;
      const r = structuredClone(txs.find((t) => t.sig === params[0])!.response) as any, k = rnd(); // one answer in five has no log or a cut one: the next can have it whole
      if (!honest && k < 0.2 && truth.some((x) => x.sig === params[0] && x.how === "broke")) r.meta.logMessages = k < 0.1 ? null : ["Log truncated", ...r.meta.logMessages];
      return r;
    }
    if (method === "getRecentPerformanceSamples") return [{ numSlots: 250, samplePeriodSecs: 60 }];
    // portfolios as they were at any time, and sometimes none
    const st = honest ? past.at(-1) : past[R(past.length)];
    return { context: { slot: honest ? slot : slot - R(9) }, value: (params[0] as string[]).map((k) => {
      const s = seats.find((x) => x.pfl === k), q = st?.get(k) ?? 0n;
      if (k === MARKET) { const b = Buffer.alloc(424); b.writeUInt32LE(MAGIC.MARKET, 0); b.set(new PublicKey(F.dex).toBytes(), RwMktOff.dex); b.writeBigUInt64LE(60_000_000n, RwMktOff.markPrice); b.writeBigUInt64LE(BigInt(S0 - 9), RwMktOff.lastOracleSlot); return bytes(b); }
      if (!s || (!honest && rnd() < 0.2)) return null;
      const b = Buffer.alloc(904), l = RwPflOff.headerSize; b.writeUInt32LE(MAGIC.PORTFOLIO, 0); b.set(new PublicKey(F.dex).toBytes(), RwPflOff.dex); b.set(new PublicKey(s.seat).toBytes(), RwPflOff.owner);
      if (q !== 0n) { b[l + RwLegOff.active] = 1; b[l + RwLegOff.side] = q > 0n ? SIDE.LONG : SIDE.SHORT; b.set(new PublicKey(MARKET).toBytes(), l + RwLegOff.market); b.writeBigUInt64LE(abs(q), l + RwLegOff.rawBasis); }
      return bytes(b);
    }) };
  };

  // ---------------------------------------------------------------- the indexer
  const store = new LocalLeanStore(":memory:"); let indexer!: Indexer, runs = false; const first = new Map<string, { i: number; size: string | null }>();
  store.db.prepare("INSERT INTO markets (slab_address,status,row) VALUES (?,'active',?)").run(MARKET, JSON.stringify({ slab_address: MARKET }));
  store.deps().rememberSeats!(seats.map(({ seat, wallet }) => ({ seat, wallet })));
  for (const s of seats) store.db.prepare("INSERT INTO lean_events VALUES (?,0,0,'portfolio_open',NULL,?,?,NULL,?,NULL,'{}')").run(`open${s.pfl}`, s.seat, s.pfl, S0 - 1);
  const boot = () => { runs = true; indexer = new Indexer({ store, rpc, programs, sources: [F.dex, LAUNCHER, F.riskController], pollMs: 1, env: { LEAN_GIVE_UP_MS: "0", LEAN_MAX_FETCH_FAILS: "6" }, market: { data: new MarketData(store.db, { launcher: LAUNCHER }, [], now), dex: F.dex, launcher: LAUNCHER }, now }); };
  const wrong: string[] = [], proven = new Set<string>(), known: Record<string, number> = {}, count = (k: string) => { known[k] = (known[k] ?? 0) + 1; };
  /** `whole`: every listed transaction must have been read */
  const check = (whole: boolean) => {
    const used = new Map<string, number>();
    for (const t of truth) {
      if (t.sig === dead) continue;
      const rows = (store.db.prepare("SELECT trader, side, size, price, is_liquidation l FROM trades WHERE tx_signature=? AND trader=?").all(t.sig, t.s.wallet) as any[]); used.set(t.sig, (used.get(t.sig) ?? 0) + rows.length);
      const told = (store.db.prepare("SELECT row FROM lean_events WHERE signature=? AND kind='unresolved_fill'").all(t.sig) as any[]).map((x) => JSON.parse(x.row).detail).filter((d) => d.op === "Liquidate" && d.portfolios?.[0] === t.s.pfl).flatMap((d) => d.unknown ?? ["row"]);
      const say = (why: string) => wrong.push(`seed ${seed} ${t.sig} ${t.how} ${t.side} ${t.size}: ${why} ${JSON.stringify(rows)} told ${JSON.stringify(told)}`);
      if (rows.length > 1) say("twice"); else if (!rows.length && (t.seen ? whole || store.seen(t.sig) : whole && JSON.stringify(told) !== '["row"]')) say("missing"); else if (rows.length && !t.seen) say("a row for a call that names no wallet");
      if (whole && !t.seen) count(`${t.how}: told`);
      for (const r of rows) {
        // a close by a trade has everything; one by Core never a side or a price, and the size when the controller's line stands before the cut
        const size = t.how === "thin" || (t.how === "broke" && !t.cut) ? String(t.size) : null, side = t.how === "thin" ? t.side : null, px = t.how === "thin" ? 60 : null;
        const key = `${t.sig} ${t.s.pfl}`, lost = !honest && t.how === "broke" && !t.cut && r.size === null && !proven.has(key); if (r.size !== null) proven.add(key); // no answer had the line so far: not known, and once known it stays
        if (r.size !== size && !lost) say("size"); if (r.side !== side) say("side"); if (r.price !== px) say("price"); if (!r.l) say("not a liquidation");
        if (JSON.stringify(told) !== (r.size === null ? '["size"]' : "[]")) say("what is unknown is not what is told");
        if (whole) count(`${t.how}${t.cut ? " cut" : lost ? " answered without its line" : ""}: ${r.size === null ? "no size" : "size"}`);
      }
    }
    for (const r of store.db.prepare("SELECT rowid i, size, tx_signature || ' ' || leg_index k FROM trades").all() as any[]) { const was = first.get(r.k); if (was && was.i !== r.i && !(was.size === null && r.size !== null)) wrong.push(`seed ${seed} ${r.k}: written again and nothing new in it, a client of the stream gets it twice`); first.set(r.k, r); }
    for (const r of store.db.prepare("SELECT tx_signature s, COUNT(*) c FROM trades WHERE is_liquidation=1 GROUP BY 1").all() as any[]) if (r.s !== dead && r.c !== (used.get(r.s) ?? 0)) wrong.push(`seed ${seed} ${r.s}: ${r.c} rows, ${used.get(r.s) ?? 0} closes`);
  };
  const total = 14 + R(16), begin = R(total + 1);
  for (let i = 0; i < total; i++) {
    step(); past.push(new Map(seats.map((s) => [s.pfl, s.pos])));
    if (i === begin) boot(); if (!runs) continue;
    if (rnd() < 0.15) boot();
    behind = !honest && rnd() < 0.3 ? R(4) : 0;
    if (!honest && !hidden && rnd() < 0.08 && txs.length) { hidden = txs[txs.length - 1 - R(Math.min(3, txs.length))].sig; left = true; } // a listing that leaves one out: what follows from it can be wrong until the node says it
    if (rnd() < 0.2) await indexer.pass([LAUNCHER], true);
    if (rnd() < 0.75) { await indexer.sample(); await indexer.pass(); }
    if (hidden && rnd() < 0.3) hidden = "";
    if (left && !hidden) left = txs.some((t, j) => !store.seen(t.sig) && txs.slice(j).some((u) => store.seen(u.sig))); // said, but not read yet
    if (!left) check(false);
  }
  hidden = ""; behind = 0; if (!runs || rnd() < 0.5) boot();
  for (let i = 0; i < 60 && (i < 4 || !indexer.complete() || txs.some((t) => !store.seen(t.sig))); i++) await indexer.pass();
  check(true);
  const day = new MarketData(store.db, { launcher: LAUNCHER }, [], now).stats(true).markets[MARKET] as any, want = unread ? null : trades;
  if (!dead) { if (day.trades24h !== want || day.volume24hE6 !== (unread ? null : String(sold))) wrong.push(`seed ${seed}: ${day.trades24h} trades and ${day.volume24hE6}, not ${want} and ${sold}`); count(unread ? "volume unknown" : "volume known"); }
  boot(); const rowsOf = () => JSON.stringify(store.db.prepare("SELECT tx_signature,leg_index,trader,side,size FROM trades ORDER BY 1,2").all()), a = rowsOf(); await indexer.pass(); await indexer.pass(); if (rowsOf() !== a) wrong.push(`seed ${seed}: a new start changes rows`);
  store.db.close();
  return { wrong, known };
}

const LIVES = Number(process.env.LIVES ?? 60), SEED = Number(process.env.SEED ?? 1);
describe("random lives", () => {
  it.each([["a node that answers from any time, leaves out, repeats and fails", false], ["a node that answers well", true]] as const)("%s", async (_n, honest) => {
    const wrong: string[] = [], known: Record<string, number> = {};
    for (let i = 0; i < LIVES; i++) { const r = await life(SEED + i + (honest ? 1_000_000 : 0), honest); wrong.push(...r.wrong); for (const [k, v] of Object.entries(r.known)) known[k] = (known[k] ?? 0) + v; }
    if (process.env.LIVES_LOG) appendFileSync(process.env.LIVES_LOG, `${_n}, from seed ${SEED}: ${LIVES} lives ${JSON.stringify(known)} wrong ${wrong.length}\n`);
    expect(wrong.slice(0, 8)).toEqual([]);
    // the lives are about something: each kind has been there
    for (const k of ["broke: size", "broke cut: no size", "thin: size", "thin cut: size", "direct: told", "takeover: told", "volume known", "volume unknown"]) expect([k, known[k] ?? 0]).toEqual([k, expect.toSatisfy((x: number) => x > 0)]);
  }, 120_000);
});
