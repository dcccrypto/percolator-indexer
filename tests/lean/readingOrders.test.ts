/**
 * What a row, an event and what is told as unknown say when a transaction is read twice or in another order: ahead of older ones, with less of its log, before the opening of its seat, in a new file, after a listing with a gap.
 * The whole Indexer against a node that is made up here. Transactions are composed, not recorded.
 */
import { EventEmitter } from "node:events";
import { readFileSync } from "node:fs";
import { Keypair, PublicKey } from "@solana/web3.js";
import { describe, expect, it } from "vitest";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { MAGIC, RwMktOff } from "../../src/lean/layout.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { StreamHub } from "../../src/lean/stream.js";

process.env.NETWORK ??= "devnet";
const F = JSON.parse(readFileSync(new URL("./fixtures/fastfill-devnet.json", import.meta.url), "utf8"));
process.env.PROGRAM_ID ??= F.core;
const LAUNCHER = Keypair.generate().publicKey.toBase58();
const programs = programsFromJson({ core: F.core, riskController: F.riskController, launcher: LAUNCHER, dex: F.dex, coreRules: "rewrite-v1" });
const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const b58 = (b: Uint8Array) => { let n = 0n, o = ""; for (const x of b) n = n * 256n + BigInt(x); for (; n > 0n; n /= 58n) o = B58[Number(n % 58n)] + o; for (const x of b) { if (x) break; o = "1" + o; } return o; };
const key = () => Keypair.generate().publicKey.toBase58();
const BLOCK = F.buy.response.blockTime as number;
const S0 = (F.live.response.slot as number) + 100;
type Ix = { programId: string; accounts: string[]; data: string; stackHeight: number };
const ix = (programId: string, accounts: string[], data: ArrayLike<number>, stackHeight = 1): Ix => ({ programId, accounts, data: b58(Uint8Array.from(data)), stackHeight });

const CFG = key(), MARKET = key(), MARKET2 = key(), LP = key(), PDA = key();
const mkSeat = () => {
  const wallet = Keypair.generate().publicKey;
  const seat = PublicKey.findProgramAddressSync([Buffer.from("seat"), new PublicKey(CFG).toBytes(), wallet.toBytes()], new PublicKey(F.riskController))[0].toBase58();
  return { wallet: wallet.toBase58(), seat, pfl: key() };
};
type Seat = ReturnType<typeof mkSeat>;

const mbytes = () => {
  const b = Buffer.alloc(424);
  b.writeUInt32LE(MAGIC.MARKET, 0);
  b.set(new PublicKey(F.dex).toBytes(), RwMktOff.dex);
  b.writeBigUInt64LE(60_000_000n, RwMktOff.markPrice);
  b.writeBigUInt64LE(BigInt(S0 - 5), RwMktOff.lastOracleSlot);
  return b;
};
const seatBytes = (s: Seat) => {
  const b = Buffer.alloc(320);
  b.writeUInt32LE(0x54534c50, 0);
  b.set(new PublicKey(s.wallet).toBytes(), 16);
  b.set(new PublicKey(CFG).toBytes(), 48);
  return b;
};
const core11 = (buyer: [string, string], seller: [string, string], q: bigint, px = 60_000_000n, m = MARKET) => {
  const d = Buffer.alloc(19);
  d[0] = 11;
  d.writeBigUInt64LE(q, 3);
  d.writeBigUInt64LE(px, 11);
  return ix(F.core, [F.dex, buyer[0], seller[0], buyer[1], seller[1], m], d, 2);
};
const vsPool = (s: Seat, buys: boolean, q: bigint, px = 60_000_000n) =>
  buys ? core11([s.pfl, s.seat], [LP, PDA], q, px) : core11([LP, PDA], [s.pfl, s.seat], q, px);
const core12 = (s: Seat, m = MARKET) => ix(F.core, [F.dex, s.pfl, m], [12], 2);
const over = (op: number, seats: Seat[], m = MARKET) =>
  ix(F.riskController, [CFG, F.core, F.dex, m, LP, PDA, "relay", "source", ...seats.flatMap((s) => [s.pfl, s.seat, "rec"])], [op], 1);
const settle = (s: Seat, m = MARKET) =>
  ix(F.riskController, [CFG, F.core, F.dex, m, LP, PDA, s.pfl, s.seat, "rec", "relay", "price"], [16], 1);
const openSeatTx = (s: Seat) => ({
  top: ix(F.riskController, [s.seat, CFG, s.wallet, F.core, F.dex, s.pfl], [11, ...Array(47).fill(0)], 1),
  inner: [ix(F.core, [F.dex, s.pfl, s.seat], [5], 2)],
});
const evtUnder = (s: Seat, how: number, qty: bigint) =>
  `Program log: 0xac, 0x${how.toString(16)}, 0x0, 0x${qty.toString(16)}, 0x${Buffer.from(new PublicKey(s.pfl).toBytes()).readBigUInt64LE(0).toString(16)}`;

function makeWorld(opts: { complete?: boolean } = {}) {
  const store = new LocalLeanStore(":memory:");
  store.db.prepare("INSERT INTO markets (slab_address,status,row) VALUES (?,'active',?)").run(MARKET, JSON.stringify({ slab_address: MARKET }));
  store.db.prepare("INSERT INTO markets (slab_address,status,row) VALUES (?,'active',?)").run(MARKET2, JSON.stringify({ slab_address: MARKET2 }));
  if (opts.complete) {
    store.setMeta("backfilled", new Date(BLOCK * 1000).toISOString());
    store.setMeta("winddown_close_v2", new Date(BLOCK * 1000).toISOString());
  }
  const txs: { sig: string; slot: number; keys: string[]; resp: any }[] = [];
  const hidden = new Set<string>();
  const logOverrides = new Map<string, (callIdx: number, orig: string[] | null) => string[] | null>();
  const fetchCount = new Map<string, number>();
  const liveAccounts = new Map<string, { owner: string; data: Uint8Array }>();
  liveAccounts.set(MARKET, { owner: F.core, data: mbytes() });
  liveAccounts.set(MARKET2, { owner: F.core, data: mbytes() });
  let clock = BLOCK * 1000 + 5000;
  let seq = 0;

  const land = (calls: { top: Ix; inner?: Ix[] }[], logs: string[] | null, extraKeys: string[] = []) => {
    seq++;
    const sig = `tx_${seq}`;
    const slot = S0 + seq;
    const all = calls.flatMap((c) => [c.top, ...(c.inner ?? [])]);
    const keys = [...new Set([key(), ...extraKeys, ...all.flatMap((i) => [i.programId, ...i.accounts])])];
    const resp = {
      slot,
      blockTime: BLOCK,
      transaction: { signatures: [sig], message: { accountKeys: keys.map((pubkey) => ({ pubkey })), instructions: calls.map((c) => c.top) } },
      meta: { err: null, logMessages: logs, innerInstructions: calls.map((c, index) => ({ index, instructions: c.inner ?? [] })).filter((x) => x.instructions.length) },
    };
    txs.push({ sig, slot, keys, resp });
    return { sig, slot };
  };

  const rpc: RpcCall = async (method, params) => {
    if (method === "getSignaturesForAddress") {
      const [addr, cfg = {}] = params as [string, { before?: string; limit?: number }];
      let list = txs.filter((t) => !hidden.has(t.sig) && t.keys.includes(addr)).reverse();
      if (cfg.before) {
        const idx = list.findIndex((t) => t.sig === cfg.before);
        list = idx >= 0 ? list.slice(idx + 1) : [];
      }
      return list.slice(0, cfg.limit ?? 1000).map((t) => ({ signature: t.sig, slot: t.slot, err: null }));
    }
    if (method === "getTransaction") {
      const sig = params[0] as string;
      const t = txs.find((x) => x.sig === sig);
      if (!t) return null;
      const c = fetchCount.get(sig) ?? 0;
      fetchCount.set(sig, c + 1);
      const clone = structuredClone(t.resp);
      const ov = logOverrides.get(sig);
      if (ov) clone.meta.logMessages = ov(c, clone.meta.logMessages);
      return clone;
    }
    if (method === "getMultipleAccounts") {
      const keys = params[0] as string[];
      return {
        context: { slot: S0 + seq + 10 },
        value: keys.map((k) => {
          const a = liveAccounts.get(k);
          return a ? { owner: a.owner, data: [Buffer.from(a.data).toString("base64"), "base64"] } : null;
        }),
      };
    }
    if (method === "getRecentPerformanceSamples") return [{ numSlots: 250, samplePeriodSecs: 60 }];
    throw new Error(`unexpected rpc ${method}`);
  };

  const makeIndexer = (later: () => number = () => 0) =>
    new Indexer({
      store,
      rpc,
      programs,
      sources: [F.dex, LAUNCHER, F.riskController],
      pollMs: 1,
      now: () => clock + later(),
      market: { data: new MarketData(store.db, { launcher: LAUNCHER }, [], () => clock), dex: F.dex, launcher: LAUNCHER },
    });

  const stats = () => new MarketData(store.db, { launcher: LAUNCHER }, [], () => clock).stats(true).markets[MARKET] as any;
  const candles = () => {
    store.db.prepare("INSERT OR IGNORE INTO candles_1m (market,t,first_ms,o,h,l,c,o_slot,c_slot) VALUES (?1,?2,?2,60000000,60000000,60000000,60000000,1,1)").run(MARKET, Math.floor(BLOCK / 60) * 60_000);
    return new MarketData(store.db, { launcher: LAUNCHER }, [], () => clock).candles(MARKET, 3600, undefined, true);
  };

  return { store, txs, hidden, logOverrides, liveAccounts, land, makeIndexer, stats, candles };
}

function attachStream(store: LocalLeanStore, query = "") {
  const hub = new StreamHub(store, null);
  const events: { event: string; id?: string; data: any }[] = [];
  const req: any = new EventEmitter();
  req.headers = {};
  req.socket = { setTimeout() {}, setNoDelay() {} };
  hub.attach(
    req,
    {
      writableLength: 0,
      writeHead() {},
      end() {},
      write(chunk: string) {
        for (const block of chunk.split("\n\n")) {
          const ev = /^event: (.+)$/m.exec(block)?.[1];
          const id = /^id: (.+)$/m.exec(block)?.[1];
          const data = /^data: (.+)$/m.exec(block)?.[1];
          if (ev && data) events.push({ event: ev, id, data: JSON.parse(data) });
        }
        return true;
      },
    } as any,
    new URLSearchParams(query),
  );
  return { hub, events };
}

describe("one transaction read twice, late, or in another order", () => {
  it("the log whole ahead of the pass, then cut: size, event and telling stay as proven", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat();
    w.store.deps().rememberSeats!([{ seat: A.seat, wallet: A.wallet }]);
    const logs = [`Program ${F.riskController} invoke [1]`, `Program ${F.core} invoke [2]`, `Program ${F.core} success`, evtUnder(A, 2, 500n), `Program ${F.riskController} success`];
    const { sig } = w.land([{ top: over(22, [A]), inner: [core12(A)] }], logs, [LAUNCHER]);
    w.logOverrides.set(sig, (c, orig) => (c === 0 ? orig : ["Log truncated"]));
    const ixer = w.makeIndexer();
    await ixer.pass([LAUNCHER], true);
    await ixer.pass();
    const t = w.store.db.prepare("SELECT size, side, price FROM trades WHERE tx_signature=?").all(sig);
    const liq = w.store.db.prepare("SELECT amount FROM lean_events WHERE signature=? AND kind='liquidation'").all(sig);
    const uf = w.store.db.prepare("SELECT row FROM lean_events WHERE signature=? AND kind='unresolved_fill'").all(sig);
    expect(t).toEqual([{ size: "500", side: null, price: null }]);
    expect(liq).toEqual([{ amount: "500" }]);
    expect(uf).toEqual([]);
  });

  it("the same in a new file that is read twice, one seat with its line and one without", async () => {
    const w = makeWorld({ complete: false });
    const A = mkSeat(), B = mkSeat();
    w.land([openSeatTx(A)], null);
    w.land([openSeatTx(B)], null);
    const logs = [
      `Program ${F.riskController} invoke [1]`,
      `Program ${F.core} invoke [2]`, `Program ${F.core} success`, evtUnder(A, 2, 500n),
      `Program ${F.core} invoke [2]`, `Program ${F.core} success`, "Log truncated",
    ];
    const { sig } = w.land([{ top: over(22, [A, B]), inner: [core12(A), core12(B)] }], logs);
    w.logOverrides.set(sig, (c, orig) => (c === 0 ? orig : null));
    const ixer = w.makeIndexer();
    await ixer.pass();
    await ixer.pass();
    const t = w.store.db.prepare("SELECT trader, size FROM trades WHERE tx_signature=? ORDER BY leg_index").all(sig);
    const liq = w.store.db.prepare("SELECT actor, amount FROM lean_events WHERE signature=? AND kind='liquidation' ORDER BY inner_index").all(sig);
    const uf = w.store.db.prepare("SELECT json_extract(row,'$.detail.portfolios[0]') p, json_extract(row,'$.detail.unknown') u FROM lean_events WHERE signature=? AND kind='unresolved_fill'").all(sig);
    expect(t).toEqual([{ trader: A.wallet, size: "500" }, { trader: B.wallet, size: null }]);
    expect(liq).toEqual([{ actor: A.wallet, amount: "500" }, { actor: B.wallet, amount: null }]);
    expect(uf).toHaveLength(1);
  });

  it("cut, then whole: the row gets its size in place, and a client of the stream has got the row once", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat();
    w.store.deps().rememberSeats!([{ seat: A.seat, wallet: A.wallet }]);
    const logs = [`Program ${F.riskController} invoke [1]`, `Program ${F.core} invoke [2]`, `Program ${F.core} success`, evtUnder(A, 2, 500n), `Program ${F.riskController} success`];
    const { sig } = w.land([{ top: over(22, [A]), inner: [core12(A)] }], logs, [LAUNCHER]);
    w.logOverrides.set(sig, (c, orig) => (c === 0 ? ["Log truncated"] : orig));
    const ixer = w.makeIndexer();
    const stream = attachStream(w.store, `trader=${A.wallet}`);
    await ixer.pass([LAUNCHER], true);
    stream.hub.pump();
    const rowid1 = (w.store.db.prepare("SELECT rowid, size FROM trades WHERE tx_signature=?").all(sig) as any[]);
    await ixer.pass();
    stream.hub.pump();
    const rowid2 = (w.store.db.prepare("SELECT rowid, size FROM trades WHERE tx_signature=?").all(sig) as any[]);
    const uf = w.store.db.prepare("SELECT row FROM lean_events WHERE signature=? AND kind='unresolved_fill'").all(sig);
    const sseTrades = stream.events.filter((e) => e.event === "trade").map((e) => ({ id: e.id, size: e.data.size, leg: e.data.leg_index }));
    stream.hub.stop();
    expect(rowid2).toEqual([{ rowid: rowid1[0].rowid, size: "500" }]);
    expect(sseTrades).toHaveLength(1);
  });

  it("SettleClose of a closed seat read ahead of the seat's opening: nothing stays told when the pass has the row, and volume and count are known", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat();
    // Seat A was opened (on dex, NOT launcher), traded via SettleClose in a tx naming LAUNCHER, and closed (no longer in liveAccounts!)
    w.land([openSeatTx(A)], null);
    const { sig } = w.land([{ top: settle(A), inner: [vsPool(A, false, 500n, 60_000_000n)] }], null, [LAUNCHER]);
    const ixer = w.makeIndexer();
    // 1. WebSocket-down peek on LAUNCHER (live.ts:349)
    await ixer.pass([LAUNCHER], true);
    // 2. Full pass reads OpenSeat, then reads sig
    await ixer.pass();
    // 3. Even a restart + another pass!
    const ixer2 = w.makeIndexer();
    await ixer2.pass();
    const trades = w.store.db.prepare("SELECT trader, size, price FROM trades WHERE tx_signature=?").all(sig);
    const ufs = w.store.db.prepare("SELECT kind, row FROM lean_events WHERE signature=? AND kind='unresolved_fill'").all(sig);
    const st = w.stats();
    const cs = w.candles();
    expect(trades).toEqual([{ trader: A.wallet, size: "500", price: 60 }]);
    expect(ufs).toEqual([]);
    expect(st).toMatchObject({ trades24h: 1, volume24hE6: "30000" });
  });

  it("the listing leaves the openings of two seats out for a while: their closes have their rows as soon as the openings come", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat(), B = mkSeat();
    const oA = w.land([openSeatTx(A)], null);
    const oB = w.land([openSeatTx(B)], null);
    const logs = [`Program ${F.riskController} invoke [1]`, `Program ${F.core} invoke [2]`, `Program ${F.core} success`, `Program ${F.core} invoke [2]`, `Program ${F.core} success`, evtUnder(B, 2, 700n), `Program ${F.riskController} success`];
    const { sig } = w.land([{ top: over(22, [A, B]), inner: [vsPool(A, false, 500n, 60_000_000n), core12(B)] }], logs);
    // Pass 1: listing omits OpenSeat for A and B (both seats closed on-chain)
    w.hidden.add(oA.sig);
    w.hidden.add(oB.sig);
    const ixer = w.makeIndexer();
    await ixer.pass();
    // Pass 2: OpenSeat appears in listing!
    w.hidden.delete(oA.sig);
    w.hidden.delete(oB.sig);
    await ixer.pass();
    // Pass 3: Restart + pass
    const ixer2 = w.makeIndexer();
    await ixer2.pass();
    const seatsInDb = w.store.db.prepare("SELECT seat, wallet FROM seats").all();
    const trades = w.store.db.prepare("SELECT trader, size, is_liquidation FROM trades WHERE tx_signature=?").all(sig);
    const ufs = w.store.db.prepare("SELECT row FROM lean_events WHERE signature=? AND kind='unresolved_fill'").all(sig);
    const st = w.stats();
    expect(trades).toHaveLength(2);
    expect(ufs).toEqual([]);
    expect(st).toMatchObject({ trades24h: 1, volume24hE6: "30000" });
  });

  it("a new file between its two readings: a trade that cannot be read stays told, also when the second listing leaves it out", async () => {
    const w = makeWorld({ complete: false });
    const A = mkSeat();
    w.land([openSeatTx(A)], null);
    // Valid trade: 100 @ 60
    w.land([{ top: settle(A), inner: [vsPool(A, false, 100n, 60_000_000n)] }], null);
    // Unreadable trade: direct Core Op 11 at mark (price 0)
    const bad = w.land([{ top: ix(F.core, [F.dex, key(), key(), key(), key(), MARKET], (() => { const d = Buffer.alloc(19); d[0] = 11; d.writeBigUInt64LE(999n, 3); return d; })(), 1) }], null);
    const ixer = w.makeIndexer();
    // Pass 1 finishes -> endCleanFullPass calls startReread() which DELETES bad's unresolved_fill!
    await ixer.pass();
    const ufBetweenPasses = w.store.events({ kind: "unresolved_fill", limit: 10 });
    // Pass 2: listing temporarily omits bad
    w.hidden.add(bad.sig);
    await ixer.pass();
    const complete = ixer.complete();
    const st = w.stats();
    expect(ufBetweenPasses.length).toBeGreaterThan(0);
    expect(st.volume24hE6).toBeNull();
  });

  it("a seat's wallet found by reading its account is kept, and an earlier clear goes under it", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat();
    // Portfolio opened by seat A, market wound down, fill of 300 recorded
    w.store.db.prepare("INSERT INTO lean_events VALUES ('op',0,0,'portfolio_open',NULL,?,?,NULL,?,?,'{}')").run(A.seat, A.pfl, S0 - 10, new Date(BLOCK * 1000).toISOString());
    w.store.db.prepare("INSERT INTO lean_events VALUES ('mc',0,0,'market_created',?,NULL,NULL,NULL,?,?,'{}')").run(MARKET, S0 - 10, new Date(BLOCK * 1000).toISOString());
    w.store.db.prepare("INSERT INTO lean_events VALUES ('wd',0,0,'market_winddown',?,NULL,NULL,NULL,?,?,'{}')").run(MARKET, S0 - 5, new Date(BLOCK * 1000).toISOString());
    w.store.db.prepare("INSERT INTO lean_events VALUES ('mc2',0,0,'market_created',?,NULL,NULL,NULL,?,?,'{}')").run(MARKET2, S0 - 10, new Date(BLOCK * 1000).toISOString());
    w.store.db.prepare("INSERT INTO lean_events VALUES ('wd2',0,0,'market_winddown',?,NULL,NULL,NULL,?,?,'{}')").run(MARKET2, S0 - 5, new Date(BLOCK * 1000).toISOString());
    w.store.db.prepare("INSERT INTO trades (tx_signature,leg_index,slab_address,trader,side,size,price,fee,is_liquidation,created_at,kind,row) VALUES ('f1',0,?,?,'long','300',60,0,0,?,NULL,'{}')").run(MARKET, A.wallet, new Date(BLOCK * 1000).toISOString());
    w.store.db.prepare("INSERT INTO lean_events VALUES ('f1',0,1000000,'fill',?,?,?,'300',?,?,?)").run(MARKET, A.wallet, A.pfl, S0 - 8, new Date(BLOCK * 1000).toISOString(), JSON.stringify({ detail: { fill_ordinal: 0 } }));
    w.store.db.prepare("INSERT INTO trades (tx_signature,leg_index,slab_address,trader,side,size,price,fee,is_liquidation,created_at,kind,row) VALUES ('f2',0,?,?,'long','400',60,0,0,?,NULL,'{}')").run(MARKET2, A.wallet, new Date(BLOCK * 1000).toISOString());
    w.store.db.prepare("INSERT INTO lean_events VALUES ('f2',0,1000000,'fill',?,?,?,'400',?,?,?)").run(MARKET2, A.wallet, A.pfl, S0 - 8, new Date(BLOCK * 1000).toISOString(), JSON.stringify({ detail: { fill_ordinal: 0 } }));

    // Tx 1: ClearDeadLeg on MARKET while seat A is NOT returned by RPC -> trader = A.seat
    const c1 = w.land([{ top: ix(F.core, [MARKET, A.pfl], [13], 1) }], null, [F.dex]);
    const ixer = w.makeIndexer();
    await ixer.pass();
    w.liveAccounts.set(A.seat, { owner: F.riskController, data: seatBytes(A) });
    const c2 = w.land([{ top: ix(F.core, [MARKET2, A.pfl], [13], 1) }], null, [F.dex]);
    await ixer.pass();
    const r1 = w.store.db.prepare("SELECT trader FROM trades WHERE tx_signature=?").all(c1.sig);
    const r2 = w.store.db.prepare("SELECT trader FROM trades WHERE tx_signature=?").all(c2.sig);
    const seatsTable = w.store.db.prepare("SELECT * FROM seats").all();
    expect(r2).toEqual([{ trader: A.wallet }]);
    expect(seatsTable).toEqual([{ seat: A.seat, wallet: A.wallet }]);
    expect(r1).toEqual([{ trader: A.wallet }]);
  });

  it("two dead-leg clears in one instruction: two rows", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat(), B = mkSeat(), wrapper = key();
    w.store.deps().rememberSeats!([{ seat: A.seat, wallet: A.wallet }, { seat: B.seat, wallet: B.wallet }]);
    w.store.db.prepare("INSERT INTO lean_events VALUES ('mc',0,0,'market_created',?,NULL,NULL,NULL,?,?,'{}')").run(MARKET, S0 - 10, new Date(BLOCK * 1000).toISOString());
    w.store.db.prepare("INSERT INTO lean_events VALUES ('wd',0,0,'market_winddown',?,NULL,NULL,NULL,?,?,'{}')").run(MARKET, S0 - 5, new Date(BLOCK * 1000).toISOString());
    for (const [i, s] of [A, B].entries()) {
      w.store.db.prepare("INSERT INTO lean_events VALUES (?,0,0,'portfolio_open',NULL,?,?,NULL,?,?,'{}')").run(`op${i}`, s.seat, s.pfl, S0 - 10, new Date(BLOCK * 1000).toISOString());
      w.store.db.prepare("INSERT INTO trades (tx_signature,leg_index,slab_address,trader,side,size,price,fee,is_liquidation,created_at,kind,row) VALUES (?,0,?,?,'long','300',60,0,0,?,NULL,'{}')").run(`f${i}`, MARKET, s.wallet, new Date(BLOCK * 1000).toISOString());
      w.store.db.prepare("INSERT INTO lean_events VALUES (?,0,1000000,'fill',?,?,?,'300',?,?,?)").run(`f${i}`, MARKET, s.wallet, s.pfl, S0 - 8, new Date(BLOCK * 1000).toISOString(), JSON.stringify({ detail: { fill_ordinal: 0 } }));
    }
    const { sig } = w.land([{ top: ix(wrapper, [MARKET, A.pfl, B.pfl], [1], 1), inner: [ix(F.core, [MARKET, A.pfl], [13], 2), ix(F.core, [MARKET, B.pfl], [13], 2)] }], null, [F.dex]);
    const ixer = w.makeIndexer();
    await ixer.pass();
    const rows = w.store.db.prepare("SELECT trader, leg_index FROM trades WHERE tx_signature=?").all(sig);
    expect(rows).toHaveLength(2);
  });

  it("cut, then whole, with another trade in between: the same row, sent once", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat(), B = mkSeat();
    w.store.deps().rememberSeats!([{ seat: A.seat, wallet: A.wallet }, { seat: B.seat, wallet: B.wallet }]);
    const logs = [`Program ${F.riskController} invoke [1]`, `Program ${F.core} invoke [2]`, `Program ${F.core} success`, evtUnder(A, 2, 500n), `Program ${F.riskController} success`];
    const { sig } = w.land([{ top: over(22, [A]), inner: [core12(A)] }], logs, [LAUNCHER]);
    w.logOverrides.set(sig, (c, orig) => (c === 0 ? ["Log truncated"] : orig));
    const ixer = w.makeIndexer();
    const stream = attachStream(w.store, `trader=${A.wallet}`);
    // Read 1 (peek, cut) -> rowid 1, size null -> emitted to SSE
    await ixer.pass([LAUNCHER], true);
    stream.hub.pump();
    // An unrelated trade lands and is recorded (rowid 2)
    w.land([{ top: settle(B), inner: [vsPool(B, false, 10n, 60_000_000n)] }], null, [LAUNCHER]);
    await ixer.pass([LAUNCHER], true);
    stream.hub.pump();
    const row1 = w.store.db.prepare("SELECT rowid, size FROM trades WHERE tx_signature=?").all(sig) as any[];
    // Read 2 (pass, whole) -> forgetCloses deletes rowid 1 and re-inserts at rowid 3 -> emitted AGAIN to SSE!
    await ixer.pass();
    stream.hub.pump();
    const row2 = w.store.db.prepare("SELECT rowid, size FROM trades WHERE tx_signature=?").all(sig) as any[];
    const sseTrades = stream.events.filter((e) => e.event === "trade").map((e) => ({ id: e.id, sig: e.data.tx_signature, leg: e.data.leg_index, size: e.data.size }));
    stream.hub.stop();
    expect(row2[0].rowid).toBe(row1[0].rowid);
    expect(sseTrades).toHaveLength(1);
  });

  it("the same for a thin seat of CloseUnder", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat();
    w.land([openSeatTx(A)], null);
    const { sig } = w.land([{ top: over(22, [A]), inner: [vsPool(A, false, 500n, 60_000_000n)] }], null, [LAUNCHER]);
    const ixer = w.makeIndexer();
    await ixer.pass([LAUNCHER], true);
    await ixer.pass();
    const trades = w.store.db.prepare("SELECT trader, size, price, is_liquidation FROM trades WHERE tx_signature=?").all(sig);
    const ufs = w.store.db.prepare("SELECT row FROM lean_events WHERE signature=? AND kind='unresolved_fill'").all(sig);
    const st = w.stats();
    expect(trades).toHaveLength(1);
    expect(ufs).toEqual([]);
    expect(st).toMatchObject({ trades24h: 1, volume24hE6: "30000" });
  });

  it("the same for a broke seat of CloseUnder", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat();
    w.land([openSeatTx(A)], null);
    const logs = [`Program ${F.riskController} invoke [1]`, `Program ${F.core} invoke [2]`, `Program ${F.core} success`, evtUnder(A, 2, 500n), `Program ${F.riskController} success`];
    const { sig } = w.land([{ top: over(22, [A]), inner: [core12(A)] }], logs, [LAUNCHER]);
    const ixer = w.makeIndexer();
    await ixer.pass([LAUNCHER], true);
    await ixer.pass();
    const trades = w.store.db.prepare("SELECT trader, size FROM trades WHERE tx_signature=?").all(sig);
    const ufs = w.store.db.prepare("SELECT row FROM lean_events WHERE signature=? AND kind='unresolved_fill'").all(sig);
    expect(trades).toEqual([{ trader: A.wallet, size: "500" }]);
    expect(ufs).toEqual([]);
  });

  it("a direct Core Op 12 that 66326597 told without saying what is unknown: it stays told, and so does the unknown volume of that day", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat();
    w.store.deps().rememberSeats!([{ seat: A.seat, wallet: A.wallet }]);
    const logs = [`Program ${F.riskController} invoke [1]`, `Program ${F.core} invoke [2]`, `Program ${F.core} success`, evtUnder(A, 2, 500n), `Program ${F.riskController} success`];
    const { sig, slot } = w.land([{ top: over(22, [A]), inner: [core12(A)] }], logs);
    // Simulate what 66326597 wrote on live RPC (no pre/post state)
    const at = new Date(BLOCK * 1000).toISOString();
    w.store.db.prepare("INSERT INTO lean_events VALUES (?,0,0,'unresolved_fill',?,NULL,NULL,NULL,?,?,?)").run(
      sig, MARKET, slot, at, JSON.stringify({ kind: "unresolved_fill", detail: { op: "Liquidate", reason: "portfolio before/after or market state not available", portfolios: [A.pfl] } }),
    );
    w.store.markSeen(sig, slot);
    const ixer = w.makeIndexer();
    await ixer.pass();
    const trades = w.store.db.prepare("SELECT * FROM trades WHERE tx_signature=?").all(sig);
    const st = w.stats();
    expect(trades).toHaveLength(0);
    expect(st.volume24hE6).toBeNull();
  });

  // a wound-down market where `s` has bought `size` contracts, all of it on record
  const at = new Date(BLOCK * 1000).toISOString();
  const event = (w: ReturnType<typeof makeWorld>, sig: string, kind: string, market: string | null, actor: string | null, subject: string | null, amount: string | null, slot: number, row: unknown = {}, inner = 0) =>
    w.store.db.prepare("INSERT INTO lean_events VALUES (?,0,?,?,?,?,?,?,?,?,?)").run(sig, inner, kind, market, actor, subject, amount, slot, at, JSON.stringify(row));
  const windDown = (w: ReturnType<typeof makeWorld>) => { event(w, "mc", "market_created", MARKET, null, null, null, S0 - 10); event(w, "wd", "market_winddown", MARKET, null, null, null, S0 - 5); };
  const bought = (w: ReturnType<typeof makeWorld>, s: Seat, size: string) => {
    w.store.db.prepare("INSERT INTO trades (tx_signature,leg_index,slab_address,trader,side,size,price,fee,is_liquidation,created_at,kind,row) VALUES (?,0,?,?,'long',?,60,0,0,?,NULL,'{}')").run(`f_${s.pfl}`, MARKET, s.wallet, size, at);
    event(w, `f_${s.pfl}`, "fill", MARKET, s.wallet, s.pfl, size, S0 - 8, { detail: { fill_ordinal: 0 } }, 1_000_000);
  };

  it("a seat account that names a wallet from which the seat's address does not come: the clear stays under the seat, and that wallet is not kept", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat(), B = mkSeat();
    windDown(w); bought(w, A, "300"); event(w, "op", "portfolio_open", null, A.seat, A.pfl, null, S0 - 10);
    w.liveAccounts.set(A.seat, { owner: F.riskController, data: seatBytes({ ...A, wallet: B.wallet }) });
    const { sig } = w.land([{ top: ix(F.core, [MARKET, A.pfl], [13], 1) }], null, [F.dex]);
    await w.makeIndexer().pass();
    expect(w.store.db.prepare("SELECT trader FROM trades WHERE tx_signature=?").all(sig)).toEqual([{ trader: A.seat }]);
    expect(w.store.db.prepare("SELECT wallet FROM seats").all()).toEqual([]);
  });

  it("a size that an older decoder wrote beside a side and a price is not proven: read again without the log, it is unknown and told", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat();
    w.store.deps().rememberSeats!([{ seat: A.seat, wallet: A.wallet }]);
    const { sig } = w.land([{ top: over(22, [A]), inner: [core12(A)] }], ["Log truncated"]);
    w.store.db.prepare("INSERT INTO trades (tx_signature,leg_index,slab_address,trader,side,size,price,fee,is_liquidation,created_at,kind,row) VALUES (?,1000,?,?,'long','999',60,0,1,?,NULL,'{}')").run(sig, MARKET, A.wallet, at);
    await w.makeIndexer().pass();
    expect(w.store.db.prepare("SELECT leg_index, trader, side, size, price FROM trades WHERE tx_signature=?").all(sig)).toEqual([{ leg_index: 1000, trader: A.wallet, side: null, size: null, price: null }]);
    expect(w.store.db.prepare("SELECT json_extract(row,'$.detail.unknown') u FROM lean_events WHERE signature=? AND kind='unresolved_fill'").all(sig)).toEqual([{ u: '["size"]' }]);
  });

  it("a new file whose second reading knows that somebody else opened the address after the clear: the clear keeps its row", async () => {
    const w = makeWorld({ complete: false });
    const A = mkSeat(), B = { ...mkSeat(), pfl: A.pfl };
    event(w, "mc", "market_created", MARKET, null, null, null, S0 - 10); bought(w, A, "300");
    w.land([openSeatTx(A)], null);
    w.land([{ top: ix(F.core, [MARKET, key()], [14], 1) }], null, [F.dex]);
    const { sig } = w.land([{ top: ix(F.core, [MARKET, A.pfl], [13], 1) }], null, [F.dex]);
    w.land([openSeatTx(B)], null);
    const ixer = w.makeIndexer();
    await ixer.pass();
    await ixer.pass();
    expect(w.store.db.prepare("SELECT trader, size FROM trades WHERE tx_signature=?").all(sig)).toEqual([{ trader: A.wallet, size: "300" }]);
  });

  it("what a later reading does not name: a close by Core loses its row, the row of a Core Trade stays", () => {
    const w = makeWorld({ complete: true });
    for (const leg of [0, 1000]) w.store.db.prepare("INSERT INTO trades (tx_signature,leg_index,slab_address,trader,size,row) VALUES ('t',?,?,'w','5','{}')").run(leg, MARKET);
    w.store.deps().forgetCloses!("t", []);
    expect(w.store.db.prepare("SELECT leg_index FROM trades WHERE tx_signature='t'").all()).toEqual([{ leg_index: 0 }]);
  });

  it("the wallet of a seat becomes known, in a pass or in a peek: the figures are not whole until the closes that waited for it are read again", async () => {
    for (const peek of [false, true]) {
      const w = makeWorld({ complete: true });
      const A = mkSeat();
      const open = w.land([openSeatTx(A)], null, [LAUNCHER]);
      w.hidden.add(open.sig);
      const { sig } = w.land([{ top: settle(A), inner: [vsPool(A, false, 500n)] }], null);
      const ixer = w.makeIndexer(), rows = () => w.store.db.prepare("SELECT trader FROM trades WHERE tx_signature=?").all(sig);
      await ixer.pass();
      expect(rows()).toEqual([]);
      // more seen transactions above it than a steady pass lists
      for (let i = 0; i < 120; i++) { const t = w.land([{ top: ix(key(), [F.dex], [1], 1) }], null); w.store.markSeen(t.sig, t.slot); }
      expect(ixer.complete()).toBe(true);
      w.hidden.delete(open.sig);
      if (peek) { w.txs.push(...w.txs.splice(0, 1)); await ixer.pass([LAUNCHER], true); }
      else { w.txs.push(...w.txs.splice(0, 1)); await ixer.pass(); }
      expect(ixer.complete()).toBe(false);
      await ixer.pass();
      expect(rows()).toEqual([{ trader: A.wallet }]);
      expect(ixer.complete()).toBe(true);
    }
  });

  it("two clears in one instruction, then a late opening of the second portfolio by somebody else: only the second row goes", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat(), B = mkSeat(), C = { ...mkSeat(), pfl: B.pfl };
    w.store.deps().rememberSeats!([{ seat: A.seat, wallet: A.wallet }, { seat: B.seat, wallet: B.wallet }]);
    windDown(w);
    for (const s of [A, B]) { bought(w, s, "300"); event(w, `op_${s.pfl}`, "portfolio_open", null, s.seat, s.pfl, null, S0 - 10); }
    const late = w.land([openSeatTx(C)], null);
    w.hidden.add(late.sig);
    const { sig } = w.land([{ top: ix(key(), [MARKET, A.pfl, B.pfl], [1], 1), inner: [ix(F.core, [MARKET, A.pfl], [13], 2), ix(F.core, [MARKET, B.pfl], [13], 2)] }], null, [F.dex]);
    const ixer = w.makeIndexer(), rows = () => w.store.db.prepare("SELECT trader FROM trades WHERE tx_signature=? ORDER BY leg_index").all(sig);
    await ixer.pass();
    expect(rows()).toEqual([{ trader: A.wallet }, { trader: B.wallet }]);
    w.hidden.delete(late.sig);
    w.txs.push(...w.txs.splice(0, 1)); // the listing has it on top
    await ixer.pass();
    expect(rows()).toEqual([{ trader: A.wallet }]);
  });

  it("the first owner's own second opening comes late, and somebody else opened the address after the clear: the clear keeps its row", async () => {
    const w = makeWorld({ complete: true });
    const A = mkSeat(), B = { ...mkSeat(), pfl: A.pfl };
    windDown(w); bought(w, A, "300");
    w.land([openSeatTx(A)], null);
    const again = w.land([openSeatTx(A)], null);
    const { sig } = w.land([{ top: ix(F.core, [MARKET, A.pfl], [13], 1) }], null, [F.dex]);
    w.land([openSeatTx(B)], null);
    w.hidden.add(again.sig);
    const ixer = w.makeIndexer(), rows = () => w.store.db.prepare("SELECT trader, size FROM trades WHERE tx_signature=?").all(sig);
    await ixer.pass();
    expect(rows()).toEqual([{ trader: A.wallet, size: "300" }]);
    w.hidden.delete(again.sig);
    w.txs.push(...w.txs.splice(1, 1)); // the listing has it on top
    await ixer.pass();
    expect(w.store.db.prepare("SELECT COUNT(*) c FROM lean_events WHERE kind='portfolio_open' AND subject=?").get(A.pfl)).toEqual({ c: 3 });
    expect(rows()).toEqual([{ trader: A.wallet, size: "300" }]);
  });

  // round 8 of the review
  const broke = (s: Seat[], sizes: bigint[]) => [`Program ${F.riskController} invoke [1]`, ...s.flatMap((x, i) => [`Program ${F.core} invoke [2]`, `Program ${F.core} success`, evtUnder(x, 2, sizes[i])]), `Program ${F.riskController} success`];
  const says = (w: ReturnType<typeof makeWorld>, sig: string) => ({
    rows: w.store.db.prepare("SELECT trader, size FROM trades WHERE tx_signature=? ORDER BY leg_index").all(sig),
    events: (w.store.db.prepare("SELECT amount FROM lean_events WHERE signature=? AND kind='liquidation' ORDER BY inner_index").all(sig) as { amount: string | null }[]).map((e) => e.amount),
    told: (w.store.db.prepare("SELECT json_extract(row,'$.detail.unknown') u FROM lean_events WHERE signature=? AND kind='unresolved_fill' ORDER BY inner_index").all(sig) as { u: string }[]).map((e) => e.u),
  });

  it("a size that is proven while the seat's wallet is not known yet stays, whatever the later answers have: in a pass, in a peek, in a new file", async () => {
    for (const [how, complete] of [["pass", true], ["peek", true], ["peek", false]] as const) {
      const w = makeWorld({ complete }), A = mkSeat(), open = w.land([openSeatTx(A)], null);
      const { sig } = w.land([{ top: over(22, [A]), inner: [core12(A)] }], broke([A], [500n]), [LAUNCHER]);
      w.logOverrides.set(sig, (c, orig) => (c === 0 ? orig : ["Log truncated"]));
      const ixer = w.makeIndexer();
      if (how === "pass") { w.hidden.add(open.sig); await ixer.pass(); await w.makeIndexer().pass(); } else await ixer.pass([LAUNCHER], true);
      expect(says(w, sig)).toEqual({ rows: [], events: [], told: ['["row"]'] });
      w.hidden.clear();
      const again = w.makeIndexer(); for (let i = 0; i < 3; i++) await again.pass();
      expect(says(w, sig)).toEqual({ rows: [{ trader: A.wallet, size: "500" }], events: ["500"], told: [] });
    }
  });

  const windDownTx = () => ({ top: ix(F.core, [MARKET, key()], [14], 1) }), clearTx = (s: Seat) => ({ top: ix(F.core, [MARKET, s.pfl], [13], 1) });
  it("a dead-leg clear whose opening, or a trade before it, was left out by the listing: it is read again when that comes, and is as in a new file", async () => {
    for (const late of ["opening", "trade", "none"]) {
      const w = makeWorld({ complete: true }), A = mkSeat();
      event(w, "mc", "market_created", MARKET, null, null, null, S0 - 10);
      const open = w.land([openSeatTx(A)], null);
      w.land([{ top: settle(A), inner: [vsPool(A, true, 300n)] }], null);
      const more = w.land([{ top: settle(A), inner: [vsPool(A, true, 200n)] }], null);
      w.land([windDownTx()], null, [F.dex]);
      const { sig } = w.land([clearTx(A)], null, [F.dex]);
      if (late !== "none") w.hidden.add(late === "opening" ? open.sig : more.sig);
      const ixer = w.makeIndexer();
      await ixer.pass();
      if (late !== "none") expect(w.store.db.prepare("SELECT size FROM trades WHERE tx_signature=?").all(sig)).not.toEqual([{ size: "500" }]);
      w.hidden.clear(); await ixer.pass();
      if (late !== "none") expect(ixer.complete()).toBe(false);
      await w.makeIndexer().pass(); await ixer.pass();
      expect(w.store.db.prepare("SELECT trader, size, closed FROM (SELECT trader, size, json_extract(row,'$.closed_side') closed FROM trades WHERE tx_signature=?)").all(sig), late).toEqual([{ trader: A.wallet, size: "500", closed: "long" }]);
      expect(ixer.complete()).toBe(true);
    }
  });

  it("a clear that is read again is reached also when it lies more than a page under the mark: the catch-up reads back to it", async () => {
    const w = makeWorld({ complete: true }), A = mkSeat();
    event(w, "mc", "market_created", MARKET, null, null, null, S0 - 10);
    const open = w.land([openSeatTx(A)], null);
    w.land([{ top: settle(A), inner: [vsPool(A, true, 300n)] }], null);
    const more = w.land([{ top: settle(A), inner: [vsPool(A, true, 200n)] }], null);
    w.land([windDownTx()], null, [F.dex]);
    const { sig } = w.land([clearTx(A)], null, [F.dex]);
    for (let i = 0; i < 1100; i++) w.land([], null, [F.dex]); // more than one page of newer ones on the clear's source
    w.hidden.add(more.sig);
    await w.makeIndexer().pass();
    w.hidden.clear();
    const ixer = w.makeIndexer();
    await ixer.pass([F.riskController]); // one source alone, as after a push: it finds the late fill, not the clear, which is to be read again
    expect(w.store.seen(sig)).toBe(false);
    await ixer.pass();
    expect(w.store.db.prepare("SELECT trader, size FROM trades WHERE tx_signature=?").all(sig)).toEqual([{ trader: A.wallet, size: "500" }]);
    expect(ixer.complete()).toBe(true);
  }, 60_000);

  it("whichever one transaction the listing leaves out until later: the clear ends as in a file that read all in time", async () => {
    const two = (a: string) => ({ top: ix(F.core, [F.dex, a, MARKET, MARKET2], [12], 1) });
    const ends: Record<string, unknown[]> = { "none": [[true, "200", "short"]], "a broke seat's close": [], "a call over two markets": [], "an earlier clear": [[true, "500", "short"]], "a fill in the clear's slot": [] };
    for (const extra of Object.keys(ends)) for (const known of [false, true]) {
      const life = async (left: number | null) => {
        const w = makeWorld({ complete: true }), A = mkSeat(), B = mkSeat(); event(w, "mc", "market_created", MARKET, null, null, null, S0 - 10);
        if (known) w.store.deps().rememberSeats!([A, B]); // then a fill has its row without the opening
        const all = [w.land([openSeatTx(A)], null), w.land([openSeatTx(B)], null), w.land([{ top: settle(A), inner: [vsPool(A, true, 300n)] }], null)];
        if (extra === "an earlier clear") all.push(w.land([clearTx(A)], null, [F.dex]));
        const sold = w.land([{ top: settle(A), inner: [vsPool(A, false, 500n)] }], null); all.push(sold);
        if (extra === "a broke seat's close") all.push(w.land([{ top: over(22, [B]), inner: [core12(B)] }], broke([B], [700n]))); else if (extra === "a call over two markets") all.push(w.land([two(key())], null));
        all.push(w.land([windDownTx()], null, [F.dex])); const { sig, slot } = w.land([clearTx(A)], null, [F.dex]);
        if (extra === "a fill in the clear's slot") { const t = w.txs.find((x) => x.sig === sold.sig)!; t.slot = t.resp.slot = slot; w.txs.splice(w.txs.indexOf(t), 1); w.txs.splice(w.txs.length - 1, 0, t); }
        if (left !== null) w.hidden.add(all[left].sig);
        const ixer = w.makeIndexer(); await ixer.pass(); w.hidden.clear(); let n = 0; do { await ixer.pass(); n++; } while (!ixer.complete() && n < 6);
        expect(ixer.complete()).toBe(true);
        return { count: all.length, end: (w.store.db.prepare("SELECT trader, size, json_extract(row,'$.closed_side') side FROM trades WHERE tx_signature=?").all(sig) as { trader: string; size: string; side: string }[]).map((x) => [x.trader === A.wallet, x.size, x.side]) };
      };
      const whole = await life(null); expect(whole.end, extra).toEqual(ends[extra]);
      for (let i = 0; i < whole.count; i++) expect((await life(i)).end, `${extra}, ${i} left out, wallets known before: ${known}`).toEqual(whole.end);
    }
  });

  it("random histories with clears, any of their transactions listed late, read in passes and peeks: the end is that of a new file", async () => {
    let rowsSeen = 0;
    for (let seed = 1; seed <= Number(process.env.CLEAR_LIVES ?? 60); seed++) {
      let x = seed * 2654435761; const dice = (n: number) => { x = Math.imul(x ^ (x >>> 15), 0x2c1b3c6d) >>> 0; x = (x + 0x9e3779b9) >>> 0; return ((x ^ (x >>> 13)) >>> 0) % n; };
      const w = makeWorld({ complete: true }), one = [mkSeat(), mkSeat(), mkSeat()], again = { ...mkSeat(), pfl: one[0].pfl }, seats = [...one, again], pos = new Map<string, bigint>();
      const born = () => { for (const m of [MARKET, MARKET2]) event(w, `mc_${m}`, "market_created", m, null, null, null, S0 - 10); };
      born(); for (const s of one) w.land([openSeatTx(s)], null, dice(3) ? [] : [LAUNCHER]);
      const clears: string[] = [], down = 6 + dice(8), end = down + 2 + dice(6);
      for (let i = 0; i < end; i++) {
        const s = seats[dice(i > 3 ? 4 : 3)], at = pos.get(s.pfl) ?? 0n, near = dice(4) ? [] : [LAUNCHER];
        if (i === down) w.land([windDownTx()], null, [F.dex]);
        else if (dice(9) === 0) w.land([openSeatTx(dice(2) ? s : again)], null, near);
        else if (i > down || dice(7) === 0) { clears.push(w.land([clearTx(s)], dice(2) && at !== 0n ? [`Program ${F.core} invoke [1]`, `Program log: 0xd, 0x0, 0x${(at < 0n ? -at : at).toString(16)}, 0x0, 0x0`, `Program ${F.core} success`] : null, [F.dex, ...near]).sig); pos.set(s.pfl, 0n); }
        else if (dice(12) === 0) { w.land([{ top: over(22, [s]), inner: [core12(s)] }], dice(2) ? broke([s], [at < 0n ? -at : at || 5n]) : null, near); pos.set(s.pfl, 0n); }
        else { const q = BigInt(1 + dice(9)) * 10n, buys = !!dice(2); w.land([{ top: settle(s), inner: [vsPool(s, buys, q)] }], null, near); pos.set(s.pfl, at + (buys ? q : -q)); }
      }
      const all = [...w.txs]; w.txs.length = 0; const late = new Set(all.filter(() => dice(4) === 0).map((t) => t.sig));
      let ixer = w.makeIndexer(); const pass = async () => { if (dice(3) === 0) await ixer.pass([LAUNCHER], true); if (dice(5) === 0) ixer = w.makeIndexer(); await ixer.pass(); };
      for (const t of all) { w.txs.push(t); if (late.has(t.sig)) w.hidden.add(t.sig); if (dice(2)) await pass(); if (dice(6) === 0) for (const h of [...w.hidden]) if (dice(2)) w.hidden.delete(h); }
      w.hidden.clear(); let n = 0; do { await ixer.pass(); n++; } while (n < 3 || (!ixer.complete() && n < 20));
      const says = () => clears.map((sig) => [w.store.db.prepare("SELECT trader, size, json_extract(row,'$.closed_side') side FROM trades WHERE tx_signature=?").all(sig), w.store.db.prepare("SELECT actor, amount FROM lean_events WHERE signature=? AND kind='dead_leg_cleared'").all(sig)]);
      const got = says(); expect(ixer.complete(), `seed ${seed}`).toBe(true);
      w.store.db.exec("DELETE FROM trades; DELETE FROM lean_events; DELETE FROM seen; DELETE FROM seats; DELETE FROM meta"); born();
      const fresh = w.makeIndexer(); for (let i = 0; i < 4; i++) await fresh.pass();
      const want = says(); rowsSeen += want.filter(([r]) => (r as unknown[]).length).length; expect(got, `seed ${seed}`).toEqual(want);
    }
    expect(rowsSeen).toBeGreaterThan(20);
  }, 120_000);

  it("a late opening while the list leaves the clears out: a row that is not proven any more goes at once, the others stay", async () => {
    const w = makeWorld({ complete: true }), A = mkSeat(), B = mkSeat(), other = { ...mkSeat(), pfl: B.pfl }, after = { ...mkSeat(), pfl: A.pfl };
    w.store.deps().rememberSeats!([A, B]); windDown(w);
    for (const s of [A, B]) { bought(w, s, "300"); event(w, `op_${s.pfl}`, "portfolio_open", null, s.seat, s.pfl, null, S0 - 10); }
    const late = [w.land([openSeatTx(other)], null), w.land([openSeatTx(A)], null)]; for (const t of late) w.hidden.add(t.sig);
    const { sig } = w.land([{ top: ix(key(), [MARKET, A.pfl, B.pfl], [1], 1), inner: [ix(F.core, [MARKET, A.pfl], [13], 2), ix(F.core, [MARKET, B.pfl], [13], 2)] }], null, [F.dex]);
    w.land([openSeatTx(after)], null);
    const ixer = w.makeIndexer(), rows = () => w.store.db.prepare("SELECT trader FROM trades WHERE tx_signature=? ORDER BY leg_index").all(sig);
    await ixer.pass(); expect(rows()).toEqual([{ trader: A.wallet }, { trader: B.wallet }]);
    w.hidden.clear(); w.hidden.add(sig); await ixer.pass(); expect(rows()).toEqual([{ trader: A.wallet }, { trader: B.wallet }]); // a listing that lacks a known signature records nothing
    await ixer.pass([F.riskController]); expect(rows()).toEqual([{ trader: A.wallet }]); // the openings are read without the clears, as after a push
    w.hidden.clear(); await ixer.pass(); await ixer.pass(); expect(rows()).toEqual([{ trader: A.wallet }]);
  });

  it("two broke seats in one call, one line of the two in the first answer: the size of one is never the other's", async () => {
    for (const waits of [2, 1, 0]) { // how many of the seats wait for their wallets, the first one first
      const w = makeWorld({ complete: true }), A = mkSeat(), B = mkSeat(), open = [w.land([openSeatTx(A)], null), w.land([openSeatTx(B)], null)];
      const logs = broke([A, B], [500n, 700n]), first = logs.map((l) => (l === evtUnder(A, 2, 500n) ? evtUnder(mkSeat(), 2, 500n) : l)); // the line of the first seat cannot be used
      const { sig } = w.land([{ top: over(22, [A, B]), inner: [core12(A), core12(B)] }], first, [LAUNCHER]);
      w.logOverrides.set(sig, (c, l) => (c === 0 ? l : null)); for (const t of open.slice(0, waits)) w.hidden.add(t.sig);
      const ixer = w.makeIndexer(); if (waits) await ixer.pass(); else await ixer.pass([LAUNCHER], true);
      w.hidden.clear(); for (let i = 0; i < 3; i++) await ixer.pass();
      expect(says(w, sig), String(waits)).toEqual({ rows: [{ trader: A.wallet, size: null }, { trader: B.wallet, size: "700" }], events: [null, "700"], told: ['["size"]'] });
      w.store.db.prepare("DELETE FROM seen WHERE signature=?").run(sig); w.store.setMeta("catchup", "x"); await w.makeIndexer().pass();
      expect(says(w, sig), String(waits)).toEqual({ rows: [{ trader: A.wallet, size: null }, { trader: B.wallet, size: "700" }], events: [null, "700"], told: ['["size"]'] });
    }
  });

  it("CloseUnder with a Core Op 12 over two markets: no row, told", async () => {
    const w = makeWorld({ complete: true }), A = mkSeat(); w.land([openSeatTx(A)], null);
    const { sig } = w.land([{ top: over(22, [A]), inner: [ix(F.core, [F.dex, A.pfl, MARKET, MARKET2], [12], 2)] }], broke([A], [500n]));
    await w.makeIndexer().pass(); expect(says(w, sig)).toEqual({ rows: [], events: [], told: ['["row"]'] });
  });

  it("a transaction that is read again and cannot be fetched for a while: its row comes when it can. One that only a peek has read is not let go", async () => {
    const w = makeWorld({ complete: true }), A = mkSeat(), open = w.land([openSeatTx(A)], null);
    const { sig } = w.land([{ top: over(22, [A]), inner: [core12(A)] }], broke([A], [500n])); w.hidden.add(open.sig);
    const ixer = w.makeIndexer(); await ixer.pass(); w.hidden.clear(); const t = w.txs.find((x) => x.sig === sig)!, resp = t.resp; t.resp = null;
    for (let i = 0; i < 5; i++) await ixer.pass(); t.resp = resp; await ixer.pass(); await ixer.pass();
    expect(says(w, sig)).toEqual({ rows: [{ trader: A.wallet, size: "500" }], events: ["500"], told: [] });
    const p = w.land([{ top: settle(A), inner: [vsPool(A, false, 500n)] }], null, [LAUNCHER]); await ixer.pass([LAUNCHER], true); expect(says(w, p.sig).rows).toHaveLength(1);
    w.txs.find((x) => x.sig === p.sig)!.resp = null; for (let i = 0; i < 25; i++) await ixer.pass();
    expect(w.store.seen(p.sig)).toBe(false);
  });

  it("a clear read again from a log that is gone keeps the size that the Core logged: fills that do not add up to it write no row", async () => {
    const w = makeWorld({ complete: true }), A = mkSeat(); event(w, "mc", "market_created", MARKET, null, null, null, S0 - 10);
    w.land([openSeatTx(A)], null);
    const fills = [300n, 200n, 100n].map((q) => w.land([{ top: settle(A), inner: [vsPool(A, true, q)] }], null));
    w.land([windDownTx()], null, [F.dex]);
    const logs = [`Program ${F.core} invoke [1]`, `Program log: 0xd, 0x0, 0x258, 0x0, 0x0`, `Program ${F.core} success`]; // 600 units
    const { sig } = w.land([clearTx(A)], logs, [F.dex]);
    w.logOverrides.set(sig, (c, l) => (c === 0 ? l : null));
    w.hidden.add(fills[1].sig); w.hidden.add(fills[2].sig);
    const rows = () => w.store.db.prepare("SELECT size FROM trades WHERE tx_signature=?").all(sig);
    const amount = () => (w.store.db.prepare("SELECT amount FROM lean_events WHERE signature=? AND kind='dead_leg_cleared'").get(sig) as { amount: string | null }).amount;
    const settleAll = async () => { for (let i = 0; i < 3; i++) await w.makeIndexer().pass(); };
    await settleAll();
    expect([rows(), amount()]).toEqual([[], "600"]);
    w.hidden.delete(fills[1].sig); await settleAll();
    expect([rows(), amount()]).toEqual([[], "600"]); // 500 is not the position
    w.hidden.delete(fills[2].sig); await settleAll();
    expect([rows(), amount()]).toEqual([[{ size: "600" }], "600"]);
  });

  it("a transaction that is let go while it waits for its row is asked for again: the row comes when the node hands it out", async () => {
    let at = 0;
    const w = makeWorld({ complete: true }), A = mkSeat(), open = w.land([openSeatTx(A)], null);
    const { sig } = w.land([{ top: over(22, [A]), inner: [core12(A)] }], broke([A], [500n])); w.hidden.add(open.sig);
    const ixer = w.makeIndexer(() => at); await ixer.pass(); w.hidden.clear(); const t = w.txs.find((x) => x.sig === sig)!, resp = t.resp; t.resp = null;
    for (let i = 0; i < 30; i++) await ixer.pass(); // more than LEAN_MAX_FETCH_FAILS, in no time
    expect([w.store.seen(sig), ixer.complete(), w.store.skipped(), says(w, sig).rows]).toEqual([true, true, 0, []]);
    at = 700_000; await ixer.pass(); // the next second look, the node still without it
    expect([w.store.seen(sig), says(w, sig).rows]).toEqual([true, []]);
    t.resp = resp; at = 1_400_000; for (let i = 0; i < 3; i++) await ixer.pass();
    expect(says(w, sig)).toEqual({ rows: [{ trader: A.wallet, size: "500" }], events: ["500"], told: [] });
  });

  /** broke-seat closes of the named seats that waited for their wallets and were let go */
  async function letGo(n = 1) {
    const clock = { at: 0 }, w = makeWorld({ complete: true }), seats = Array.from({ length: n }, mkSeat);
    const opens = seats.map((s) => w.land([openSeatTx(s)], null));
    const closes = seats.map((s) => w.land([{ top: over(22, [s]), inner: [core12(s)] }], broke([s], [500n])));
    for (const o of opens) w.hidden.add(o.sig);
    const ixer = w.makeIndexer(() => clock.at); await ixer.pass(); w.hidden.clear();
    const txs = closes.map((c) => w.txs.find((x) => x.sig === c.sig)!), resps = txs.map((t) => t.resp); for (const t of txs) t.resp = null;
    for (let i = 0; i < 25 * n; i++) await ixer.pass();
    for (const c of closes) expect(w.store.seen(c.sig)).toBe(true);
    return { w, seats, closes, txs, resps, ixer, clock };
  }

  it("one that is asked for again stays owed until it is read, also when the next listing leaves it out", async () => {
    const t = await letGo(), sig = t.closes[0].sig;
    const later = (n: number, by: number) => { for (let i = 0; i < n; i++) { const f = t.w.land([], null, [F.dex, F.riskController]), x = t.w.txs.find((y) => y.sig === f.sig)!; x.slot = x.resp.slot = f.slot + by; } };
    later(1100, 10_000); later(10, 30_000); // the second look's first page goes past its cut, so it does not come to this one
    for (let i = 0; i < 3; i++) await t.ixer.pass();
    t.txs[0].resp = t.resps[0]; t.w.hidden.add(sig); t.clock.at = 700_000; await t.ixer.pass(); await t.ixer.pass();
    t.w.hidden.clear(); t.clock.at = 1_400_000; for (let i = 0; i < 3; i++) await t.ixer.pass();
    expect(says(t.w, sig).rows).toEqual([{ trader: t.seats[0].wallet, size: "500" }]);
  }, 60_000);

  it("one that the node answers with an error does not keep the others from being asked for", async () => {
    const t = await letGo(2);
    t.txs[0].resp = { get broken(): never { throw new Error("node error"); } }; t.txs[1].resp = t.resps[1];
    t.clock.at = 700_000; for (let i = 0; i < 4; i++) await t.ixer.pass();
    expect(says(t.w, t.closes[1].sig).rows).toEqual([{ trader: t.seats[1].wallet, size: "500" }]);
  });

  it("one that was let go and fails again holds newer ones for one pass, not for the patience again", async () => {
    const t = await letGo(), C = mkSeat(); t.w.land([openSeatTx(C)], null); await t.ixer.pass();
    let answers = 0; Object.defineProperty(t.txs[0], "resp", { get: () => (answers++ === 0 ? t.resps[0] : null) }); // there when asked for, gone when read
    t.clock.at = 700_000; await t.ixer.pass();
    const next = t.w.land([{ top: settle(C), inner: [vsPool(C, false, 500n)] }], null);
    await t.ixer.pass(); await t.ixer.pass(); await t.ixer.pass();
    expect(says(t.w, next.sig).rows).toHaveLength(1);
  });

  it("a new file keeps the size that the Core logged, too: its second reading of a clear can come without the log", async () => {
    const w = makeWorld({ complete: false }), A = mkSeat(); event(w, "mc", "market_created", MARKET, null, null, null, S0 - 10);
    w.land([openSeatTx(A)], null);
    const fills = [300n, 200n, 100n].map((q) => w.land([{ top: settle(A), inner: [vsPool(A, true, q)] }], null));
    w.land([windDownTx()], null, [F.dex]);
    const { sig } = w.land([clearTx(A)], [`Program ${F.core} invoke [1]`, `Program log: 0xd, 0x0, 0x258, 0x0, 0x0`, `Program ${F.core} success`], [F.dex]);
    w.logOverrides.set(sig, (c, l) => (c === 0 ? l : null));
    w.hidden.add(fills[1].sig); w.hidden.add(fills[2].sig);
    const ixer = w.makeIndexer(); for (let i = 0; i < 3; i++) await ixer.pass();
    expect([w.store.db.prepare("SELECT size FROM trades WHERE tx_signature=?").all(sig), w.store.db.prepare("SELECT amount FROM lean_events WHERE signature=? AND kind='dead_leg_cleared'").all(sig)]).toEqual([[], [{ amount: "600" }]]);
  });

  it("two clears of one slot do not have each other read again and again", async () => {
    const w = makeWorld({ complete: true }), A = mkSeat(), B = mkSeat(); event(w, "mc", "market_created", MARKET, null, null, null, S0 - 10);
    const open = w.land([openSeatTx(A)], null); w.land([openSeatTx(B)], null); for (const s of [A, B]) w.land([{ top: settle(s), inner: [vsPool(s, true, 300n)] }], null);
    w.land([windDownTx()], null, [F.dex]);
    const c = [A, B, A].map((s) => w.land([clearTx(s)], null, [F.dex])), slot = c[0].slot; for (const t of w.txs.filter((x) => c.some((y) => y.sig === x.sig))) t.slot = t.resp.slot = slot;
    w.hidden.add(open.sig); const ixer = w.makeIndexer(); await ixer.pass(); w.hidden.clear();
    let passes = 0; do { await ixer.pass(); passes++; } while (!ixer.complete() && passes < 10);
    expect(passes).toBeLessThanOrEqual(3);
  });

  it("a peek reads a transaction again that has a clear's row and two broke seats: the clear stays, and the closes change with what is told", async () => {
    const w = makeWorld({ complete: true }), A = mkSeat(), B = mkSeat(), C = mkSeat(); event(w, "mc", "market_created", MARKET, null, null, null, S0 - 10);
    w.land([openSeatTx(A)], null); w.land([openSeatTx(C)], null); const oB = w.land([openSeatTx(B)], null, [LAUNCHER]);
    w.land([{ top: settle(C), inner: [vsPool(C, true, 300n)] }], null); w.land([windDownTx()], null, [F.dex]);
    const logs = [`Program ${F.core} invoke [1]`, `Program ${F.core} success`, ...broke([A, B], [500n, 700n])];
    const { sig } = w.land([clearTx(C), { top: over(22, [A, B], MARKET2), inner: [core12(A, MARKET2), core12(B, MARKET2)] }], logs, [LAUNCHER]);
    w.logOverrides.set(sig, (c, l) => (c === 0 ? null : l)); w.hidden.add(oB.sig);
    const ixer = w.makeIndexer(); await ixer.pass();
    expect(says(w, sig)).toEqual({ rows: [{ trader: A.wallet, size: null }, { trader: C.wallet, size: "300" }], events: [null], told: ['["size"]', '["row"]'] });
    w.hidden.clear(); await ixer.pass([LAUNCHER], true);
    const end = { rows: [{ trader: A.wallet, size: "500" }, { trader: B.wallet, size: "700" }, { trader: C.wallet, size: "300" }], events: ["500", "700"], told: [] };
    const cleared = () => w.store.db.prepare("SELECT actor, amount FROM lean_events WHERE signature=? AND kind='dead_leg_cleared'").all(sig);
    expect(says(w, sig)).toEqual(end); expect(cleared()).toEqual([{ actor: C.wallet, amount: "300" }]); await ixer.pass(); await ixer.pass(); expect(says(w, sig)).toEqual(end); expect(cleared()).toEqual([{ actor: C.wallet, amount: "300" }]);
  });

  it("the same with a seat that is not broke as the one that waited for its wallet", async () => {
    const w = makeWorld({ complete: true }), A = mkSeat(), B = mkSeat(), C = mkSeat(); event(w, "mc", "market_created", MARKET, null, null, null, S0 - 10);
    w.land([openSeatTx(A)], null); w.land([openSeatTx(C)], null); const oB = w.land([openSeatTx(B)], null, [LAUNCHER]);
    w.land([{ top: settle(C), inner: [vsPool(C, true, 300n)] }], null); w.land([windDownTx()], null, [F.dex]);
    const logs = [`Program ${F.core} invoke [1]`, `Program ${F.core} success`, `Program ${F.riskController} invoke [1]`, `Program ${F.core} invoke [2]`, `Program ${F.core} success`, `Program ${F.core} invoke [2]`, `Program ${F.core} success`, evtUnder(A, 2, 500n), evtUnder(B, 1, 700n), `Program ${F.riskController} success`];
    const { sig } = w.land([clearTx(C), { top: over(22, [A, B], MARKET2), inner: [core12(A, MARKET2), core11([LP, PDA], [B.pfl, B.seat], 700n, 60_000_000n, MARKET2)] }], logs, [LAUNCHER]);
    w.logOverrides.set(sig, (c, l) => (c === 0 ? null : l)); w.hidden.add(oB.sig);
    const ixer = w.makeIndexer(); await ixer.pass();
    expect(says(w, sig).rows).toEqual([{ trader: A.wallet, size: null }, { trader: C.wallet, size: "300" }]); expect(says(w, sig).told).toHaveLength(2);
    w.hidden.clear(); await ixer.pass([LAUNCHER], true);
    const end = [{ trader: B.wallet, size: "700" }, { trader: A.wallet, size: "500" }, { trader: C.wallet, size: "300" }];
    expect(says(w, sig)).toMatchObject({ rows: end, told: [] }); await ixer.pass(); await ixer.pass(); expect(says(w, sig)).toMatchObject({ rows: end, told: [] });
  });

  it("a close is read again and the node does not have it any more: newer trades do not wait for it for long, nothing is given up on, and it stays told", async () => {
    const w = makeWorld({ complete: true }), A = mkSeat(), C = mkSeat(), open = w.land([openSeatTx(A)], null); w.land([openSeatTx(C)], null);
    const { sig } = w.land([{ top: over(22, [A]), inner: [core12(A)] }], null); w.hidden.add(open.sig);
    const ixer = w.makeIndexer(); await ixer.pass(); w.hidden.clear(); w.txs.find((t) => t.sig === sig)!.resp = null;
    const next = w.land([{ top: settle(C), inner: [vsPool(C, false, 500n)] }], null);
    for (let i = 0; i < 25; i++) await ixer.pass();
    expect(w.store.db.prepare("SELECT trader FROM trades WHERE tx_signature=?").all(next.sig)).toEqual([{ trader: C.wallet }]);
    expect(says(w, sig).told).toEqual(['["row"]']); expect(w.store.skipped()).toBe(0); expect(ixer.complete()).toBe(true);
  });

  it("a trade that is told as unknown is read again from an answer without a block time: it stays in its day", async () => {
    const w = makeWorld({ complete: false }), A = mkSeat(); w.land([openSeatTx(A)], null);
    const bad = w.land([{ top: ix(F.core, [F.dex, key(), key(), key(), key(), MARKET], (() => { const d = Buffer.alloc(19); d[0] = 11; d.writeBigUInt64LE(999n, 3); return d; })(), 1) }], null);
    const ixer = w.makeIndexer(); await ixer.pass(); w.txs.find((t) => t.sig === bad.sig)!.resp.blockTime = null; await ixer.pass(); await ixer.pass();
    expect(w.store.db.prepare("SELECT block_time b, json_extract(row,'$.block_time') r FROM lean_events WHERE signature=? AND kind='unresolved_fill'").all(bad.sig)).toEqual([{ b: at, r: at }]);
    expect(w.stats().volume24hE6).toBeNull();
  });
});
