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

  const makeIndexer = () =>
    new Indexer({
      store,
      rpc,
      programs,
      sources: [F.dex, LAUNCHER, F.riskController],
      pollMs: 1,
      now: () => clock,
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
});
