/**
 * RiskController ops 16 SettleClose, 22 CloseUnder, 23 CloseTwo (percolator-lean Companions/PoolOrders.lean): closes that send their own Core Trade (or Core Op 12).
 * NOT recorded transactions: none of these ops was at hand. They are BUILT here with the account lists of companions/client/orders.ts (`settleClose`, `closeUnder`, `closeTwo`) and
 * the Core calls of `cpiSeatTrade` / `cpiPairTrade` / `cpiCloseBroke`, around the real seats of fixtures/fastfill-devnet.json (their addresses, wallets, portfolios and pools).
 */
import { readFileSync } from "node:fs";
import { Keypair, PublicKey } from "@solana/web3.js";
import { describe, expect, it } from "vitest";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { ingestLean, programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { MAGIC, RwLegOff, RwMktOff, RwPflOff, SIDE } from "../../src/lean/layout.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";
import type { StateReader } from "../../src/lean/types.js";

process.env.NETWORK ??= "devnet";
const F = JSON.parse(readFileSync(new URL("./fixtures/fastfill-devnet.json", import.meta.url), "utf8"));
process.env.PROGRAM_ID ??= F.core;
const programs = programsFromJson({ core: F.core, riskController: F.riskController, dex: F.dex, coreRules: "rewrite-v1" });
const fixtureRc = (n: "buy" | "live") => leanTxFromParsed(F[n].signature, structuredClone(F[n].response)).instructions.find((i) => i.programId === F.riskController)!.accounts;
const [CFG, , , MARKET, LP, PDA, PFL, SEAT] = fixtureRc("buy");
const [CFG2, , , MARKET2, LP2, PDA2, PFL2, SEAT2] = fixtureRc("live"); // another pool
const WALLET = "GgyG8D76fvRi2EgDemaNPeAgJ3aA3GrZBZVMWLPHye2D", WALLET2 = "2pqzC18muEHPDieMzEbFekEub8cYEki9MikfXwSuL1si";
const key = () => Keypair.generate().publicKey.toBase58();
type Seat = { pfl: string; seat: string; wallet: string };
const A: Seat = { pfl: PFL, seat: SEAT, wallet: WALLET }, LIVE: Seat = { pfl: PFL2, seat: SEAT2, wallet: WALLET2 };
const more = (): Seat => { const w = Keypair.generate().publicKey; return { wallet: w.toBase58(), pfl: key(), seat: PublicKey.findProgramAddressSync([Buffer.from("seat"), new PublicKey(CFG).toBytes(), w.toBytes()], new PublicKey(F.riskController))[0].toBase58() }; };
const B = more();
const lookup = (...s: Seat[]) => (x: string) => s.find((y) => y.seat === x)?.wallet ?? null;

const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
function b58(b: Uint8Array): string {
  let n = 0n, out = "";
  for (const x of b) n = n * 256n + BigInt(x);
  for (; n > 0n; n /= 58n) out = B58[Number(n % 58n)] + out;
  for (const x of b) { if (x) break; out = "1" + out; }
  return out;
}
type Ix = { programId: string; accounts: string[]; data: string; stackHeight?: number };
const ix = (programId: string, accounts: string[], data: ArrayLike<number>): Ix => ({ programId, accounts, data: b58(Uint8Array.from(data)), stackHeight: 2 });
/** Core Op 11: [11, buyer only reduces, seller only reduces, qty, price] on [dex, buyer pfl, seller pfl, buyer, seller, market] */
function coreTrade(buyer: [string, string], seller: [string, string], qty: bigint, px: bigint, only: [number, number]): Ix {
  const d = Buffer.alloc(19); d[0] = 11; d[1] = only[0]; d[2] = only[1]; d.writeBigUInt64LE(qty, 3); d.writeBigUInt64LE(px, 11);
  return ix(F.core, [F.dex, buyer[0], seller[0], buyer[1], seller[1], MARKET], d);
}
/** the same calls in the live seat's own pool */
const elsewhere: Record<string, string> = { [CFG]: CFG2, [MARKET]: MARKET2, [LP]: LP2, [PDA]: PDA2 };
const inLivePool = <T extends { accounts: string[] }>(x: T): T => ({ ...x, accounts: x.accounts.map((a) => elsewhere[a] ?? a) });
/** a seat against the pool; `buys`: the close buys (the position was short) */
const vsPool = (s: Seat, buys: boolean, qty: bigint, px: bigint) => buys ? coreTrade([s.pfl, s.seat], [LP, PDA], qty, px, [1, 0]) : coreTrade([LP, PDA], [s.pfl, s.seat], qty, px, [0, 1]);
/** op 12 on a seat's portfolio */
const coreBroke = (s: Seat) => ix(F.core, [F.dex, s.pfl, MARKET], [12]);
const rec = (s: Seat) => `rec${s.pfl}`.slice(0, 40);
const settle = (s: Seat, data: number[] = [16]) => ({ accounts: [CFG, F.core, F.dex, MARKET, LP, PDA, s.pfl, s.seat, rec(s), "relayCfg", "price"], data });
const over = (op: number, seats: Seat[]) => ({ accounts: [CFG, F.core, F.dex, MARKET, LP, PDA, "relayCfg", "source", ...seats.flatMap((s) => [s.pfl, s.seat, rec(s)])], data: [op] });

const isBroke = (i: Ix) => i.programId === F.core && i.data === b58(Uint8Array.from([12]));
const line = (pfl: string, qty: bigint) => `Program log: 0xac, 0x2, 0x0, 0x${qty.toString(16)}, 0x${Buffer.from(new PublicKey(pfl).toBytes()).readBigUInt64LE(0).toString(16)}`;
/** what the controller logs: a line for each seat that went by Core Op 12, right after it. `sizes`: in contracts, 500 if not given */
const logsOf = (calls: { inner: Ix[] }[], sizes: bigint[] = []) => { let n = 0; return calls.flatMap((c) => [`Program ${F.riskController} invoke [1]`, ...c.inner.flatMap((i) => [`Program ${i.programId} invoke [2]`, `Program ${i.programId} success`, ...(isBroke(i) ? [line(i.accounts[1], sizes[n++] ?? 500n)] : [])]), `Program ${F.riskController} success`]); };

let count = 0;
const BLOCK = F.buy.response.blockTime as number;
function response(calls: { accounts: string[]; data: number[]; inner: Ix[] }[]) {
  const top: Ix[] = calls.map((c) => ix(F.riskController, c.accounts, c.data));
  const keys = [...new Set([key(), ...top.flatMap((i) => i.accounts), ...calls.flatMap((c) => c.inner.flatMap((i) => [i.programId, ...i.accounts])), F.riskController])];
  const signature = `close${++count}`;
  return { signature, response: { slot: F.live.response.slot + count, blockTime: BLOCK, transaction: { signatures: [signature], message: { accountKeys: keys.map((pubkey) => ({ pubkey })), instructions: top } },
    meta: { err: null, logMessages: calls.some((c) => c.inner.some(isBroke)) ? logsOf(calls) : null, innerInstructions: calls.map((c, index) => ({ index, instructions: c.inner })) } } };
}
const call = (c: { accounts: string[]; data: number[] }, ...inner: Ix[]) => ({ ...c, inner });
const built = (...calls: ReturnType<typeof call>[]) => { const r = response(calls); return leanTxFromParsed(r.signature, r.response); };
const none = () => undefined;
const decode = (t: ReturnType<typeof built>, look = lookup(A, B), states: StateReader = none) => decodeLeanTransaction(t, programs, states, undefined, look);
const open = (d: ReturnType<typeof decode>) => d.unresolved.filter((u) => !u.rowWritten);

/** portfolio and market bytes, for the Core Op 12 whose size is read from them */
const portfolio = (owner: string, qty: bigint, side: number = SIDE.LONG) => portfolioIn(MARKET, owner, qty, side);
function portfolioIn(market: string, owner: string, qty: bigint, side: number = SIDE.LONG): Uint8Array {
  const b = Buffer.alloc(904); b.writeUInt32LE(MAGIC.PORTFOLIO, 0); b.set(new PublicKey(F.dex).toBytes(), RwPflOff.dex); b.set(new PublicKey(owner).toBytes(), RwPflOff.owner);
  if (qty > 0n) { const l = RwPflOff.headerSize; b[l + RwLegOff.active] = 1; b[l + RwLegOff.side] = side; b.set(new PublicKey(market).toBytes(), l + RwLegOff.market); b.writeBigUInt64LE(qty, l + RwLegOff.rawBasis); }
  return b;
}
const marketBytes = () => { const b = Buffer.alloc(424); b.writeUInt32LE(MAGIC.MARKET, 0); b.set(new PublicKey(F.dex).toBytes(), RwMktOff.dex); b.writeBigUInt64LE(60_000_000n, RwMktOff.markPrice); return b; };
const brokeStates = (owner: string, pfl: string): StateReader => (k) => (k === pfl ? { pre: portfolio(owner, 500n), post: portfolio(owner, 0n) } : k === MARKET ? { pre: marketBytes(), post: marketBytes() } : undefined);

describe("SettleClose (op 16) is the wallet's ordinary close", () => {
  it.each([[false, "short", [16]], [true, "long", [16]], [false, "short", [16, 1]]] as const)("buys %s -> side %s, data %s", (buys, side, data) => {
    const d = decode(built(call(settle(A, [...data]), vsPool(A, buys, 700n, 61_000_000n))));
    expect(d.trades).toMatchObject([{ trader: WALLET, side, size: "700", price: 61, slab_address: MARKET, is_liquidation: false }]);
    expect(d.events.find((e) => e.kind === "fill")).toMatchObject({ actor: WALLET, subject: PFL, detail: { via: "SettleClose", seat: SEAT, taker_portfolio: PFL, lp_portfolio: LP } });
    expect(d.events.filter((e) => e.kind === "liquidation" || e.kind === "unresolved_fill")).toEqual([]);
    expect(open(d)).toEqual([]);
  });
});

describe("CloseUnder (op 22) is a liquidation of the wallet", () => {
  it("8 seats in one call: 8 rows, one for each Core Trade, under the wallets, the side that of the closed position", () => {
    const seats = [A, B, more(), more(), more(), more(), more(), more()];
    const d = decode(built(call(over(22, seats), ...seats.map((s, i) => vsPool(s, i % 2 === 1, 100n + BigInt(i), 60_000_000n)))), lookup(...seats));
    expect(d.trades.map((t) => [t.trader, t.size, t.side, t.is_liquidation, t.leg_index])).toEqual(seats.map((s, i) => [s.wallet, String(100 + i), i % 2 ? "short" : "long", true, i]));
    expect(d.events.filter((e) => e.kind === "liquidation").map((e) => [e.actor, e.subject, e.amount, e.detail.victim_side])).toEqual(seats.map((s, i) => [s.wallet, s.pfl, String(100 + i), i % 2 ? "short" : "long"]));
    expect(open(d)).toEqual([]);
  });
  it("a seat that owes more than it has goes by Core Op 12: the row names the wallet, not the seat", () => {
    const d = decode(built(call(over(22, [A]), coreBroke(A))), lookup(A), brokeStates(SEAT, PFL));
    expect(d.trades).toMatchObject([{ trader: WALLET, side: "long", size: "500", is_liquidation: true }]);
    expect(d.events.find((e) => e.kind === "liquidation")).toMatchObject({ actor: WALLET, subject: PFL, detail: { via: "CloseUnder", seat: SEAT } });
  });
  it("on a side that was cut before, its size is the contracts that the controller names for this portfolio, not the units of the account", () => {
    const c = call(over(22, [B, A]), coreBroke(B), coreBroke(A)), t = built(c); t.logs = logsOf([c], [7n, 315n]);
    const d = decode(t, lookup(A, B), brokeStates(SEAT, PFL));
    expect(d.trades).toMatchObject([{ trader: WALLET, side: "long", size: "315", is_liquidation: true }]);
    expect(d.events.find((e) => e.kind === "liquidation")).toMatchObject({ amount: "315", detail: { closed_raw: "500" } });
  });
  it("a log that was cut before the controller's line (somebody else's lines fill it first): the size is not known, and the account's units are not given for it", () => {
    const t = built(call(over(22, [A]), coreBroke(A)));
    for (const logs of [[`Program ${F.riskController} invoke [1]`, `Program ${F.core} invoke [2]`, "Log truncated"], null]) {
      t.logs = logs;
      const d = decode(t, lookup(A), brokeStates(SEAT, PFL));
      expect(d.trades).toEqual([]);
      expect(open(d)).toMatchObject([{ op: "Liquidate", reason: "the log is cut before the controller's line with the size, or missing", scope: { slab: MARKET, portfolios: [PFL] } }]);
    }
    t.logs = logsOf([call(over(22, [B]), coreBroke(B))]); // its line names another portfolio
    expect(decode(t, lookup(A), brokeStates(SEAT, PFL)).trades).toEqual([]);
    t.logs = logsOf([call(over(22, [A]), coreBroke(A))]).filter((x) => !x.startsWith("Program log")); // a whole log without that line: a controller from before it
    expect(decode(t, lookup(A), brokeStates(SEAT, PFL)).trades).toMatchObject([{ size: "500" }]);
  });
  it("two broke seats in one call whose portfolio addresses begin with the same 8 bytes: each has its own size", () => {
    const like = new PublicKey(PFL).toBytes(); like[20] ^= 1; const T: Seat = { ...B, pfl: new PublicKey(like).toBase58() }, c = call(over(22, [T, A]), coreBroke(T), coreBroke(A)), t = built(c); t.logs = logsOf([c], [7n, 315n]);
    const states: StateReader = (k) => (k === T.pfl ? { pre: portfolio(T.seat, 9n), post: portfolio(T.seat, 0n) } : brokeStates(SEAT, PFL)(k));
    expect(decode(t, lookup(A, T), states).trades.map((x) => [x.trader, x.size])).toEqual([[T.wallet, "7"], [WALLET, "315"]]);
  });
  it("one call with a seat against the pool and a broke one: the first one's event has the same key whether the other can be sized or not", () => {
    for (const t of [built(call(over(22, [B, A]), vsPool(B, false, 100n, 60_000_000n), coreBroke(A))), built(call(over(22, [A, B]), coreBroke(A), vsPool(B, false, 100n, 60_000_000n)))]) {
    const keys = (d: ReturnType<typeof decode>) => d.events.filter((e) => e.kind === "liquidation").map((e) => `${e.actor} ${e.inner_index}`), both = keys(decode(t, lookup(A, B), brokeStates(SEAT, PFL))), one = keys(decode(t));
    expect([new Set(both).size, new Set(both.map((k) => k.split(" ")[1])).size, one.length]).toEqual([2, 2, 1]);
    expect(both).toContain(one[0]); }
  });
  it("Core Op 12 of a seat whose wallet is not known: no row, and the seat account is asked for", () => {
    const d = decode(built(call(over(22, [A]), coreBroke(A))), () => null, brokeStates(SEAT, PFL));
    expect(d.trades).toEqual([]);
    expect(open(d)).toMatchObject([{ op: "Liquidate", seat: { address: SEAT, rcProgram: F.riskController } }]);
  });
  it("anybody's own Core Op 12 on a seat's portfolio, and the dead-leg clear in a wind-down, name the wallet too", () => {
    const t = built(call(over(22, [A]), coreBroke(A)));
    t.instructions = [{ ...t.instructions[0].inner[0], stackHeight: 1, inner: [] }];
    expect(decode(t, lookup(A), brokeStates(SEAT, PFL)).trades).toMatchObject([{ trader: WALLET, is_liquidation: true }]);
    const asked = decode(t, () => null, brokeStates(SEAT, PFL));
    expect(asked.unresolved).toMatchObject([{ rowWritten: true, seat: { address: SEAT } }]);
    t.instructions = [{ programId: F.core, accounts: [MARKET, PFL], data: Uint8Array.from([13]), stackHeight: 1, inner: [] }];
    const clear = decodeLeanTransaction(t, programs, brokeStates(SEAT, PFL), { ownsAccount: () => true, ownerOfPortfolio: () => SEAT, windDownSlot: () => 1, netPosition: () => null, marketOfLauncherRecord: () => null }, lookup(A));
    expect(clear.trades).toMatchObject([{ trader: WALLET, kind: "wind_down_close" }]);
    expect(clear.events.find((e) => e.kind === "dead_leg_cleared")).toMatchObject({ actor: WALLET });
  });
});

describe("CloseTwo (op 23): a long seat sells to a short seat", () => {
  it("one Core Trade, one row, the buyer's (the short), not a liquidation: the volume counts once", () => {
    const d = decode(built(call(over(23, [A, B]), coreTrade([B.pfl, B.seat], [A.pfl, A.seat], 40n, 59_000_000n, [1, 1]))));
    expect(d.trades).toMatchObject([{ trader: B.wallet, side: "long", size: "40", price: 59, is_liquidation: false }]);
    expect(d.events.find((e) => e.kind === "fill")!.detail).toMatchObject({ via: "CloseTwo", other_portfolio: A.pfl, other_seat: A.seat, other_wallet: WALLET });
    expect(open(d)).toEqual([]);
  });
});

describe("what is not known or does not agree gives no row", () => {
  it.each([["16", settle(A)], ["22", over(22, [A])]] as const)("op %s, wallet not known: the reason and the seat to read, never the seat as trader", (_n, c) => {
    const d = decode(built(call(c, vsPool(A, false, 5n, 60_000_000n))), () => null);
    expect(d.trades).toEqual([]);
    expect(open(d)).toMatchObject([{ reason: expect.stringContaining(`the wallet of seat ${SEAT} is not known`), seat: { address: SEAT } }]);
    expect(d.events.filter((e) => e.kind === "unresolved_fill")).toHaveLength(1);
  });
  const good = vsPool(A, false, 5n, 60_000_000n);
  it.each([
    ["SettleClose", "another seat's portfolio", settle(B), good],
    ["SettleClose", "no price", settle(A), vsPool(A, false, 5n, 0n)],
    ["SettleClose", "not against the pool", settle(A), coreTrade([B.pfl, B.seat], [A.pfl, A.seat], 5n, 1n, [1, 1])],
    ["SettleClose", "not against the pool, and the seat buys", settle(A), coreTrade([A.pfl, A.seat], [B.pfl, B.seat], 5n, 1n, [1, 1])],
    ["CloseUnder", "a seat that the call does not name", over(22, [B]), good],
    ["CloseTwo", "the two the wrong way round", over(23, [A, B]), coreTrade([A.pfl, A.seat], [B.pfl, B.seat], 5n, 1n, [1, 1])],
  ] as const)("%s: %s", (name, _why, c, core) => {
    const d = decode(built(call(c, core)));
    expect(d.trades).toEqual([]);
    expect(open(d).map((u) => u.reason)).toEqual([expect.stringContaining(`does not match its ${name}`)]);
  });
});

describe("a close that does nothing (no Core call) still says whose dex it is", () => {
  it.each([["16", settle(A)], ["22", over(22, [A])], ["23", over(23, [A, B])]] as const)("op %s", (_n, c) => {
    expect(decode(built(call(c)))).toMatchObject({ foreignDex: 0, ownerUnknown: [], trades: [] });
    const other = key();
    expect(decode(built(call({ ...c, accounts: c.accounts.map((a) => (a === F.dex ? other : a)) })))).toMatchObject({ foreignDex: 1, ownerUnknown: [], trades: [], events: [] });
  });
});

/** the built transactions as a chain, oldest first */
function chain(list: ReturnType<typeof response>[], accounts: Record<string, unknown> = {}) {
  const reads: string[][] = [];
  const rpc: RpcCall = async (method, params) => {
    if (method === "getSignaturesForAddress") return [...list].reverse().map((t) => ({ signature: t.signature, slot: t.response.slot, err: null }));
    if (method === "getTransaction") return list.find((t) => t.signature === params[0])!.response;
    if (method === "getMultipleAccounts") { const k = params[0] as string[]; if (k.includes(SEAT2)) reads.push(k); return { context: { slot: 999_999_999 }, value: k.map((x) => accounts[x] ?? null) }; }
    throw new Error(method);
  };
  return { rpc, reads };
}
const seatsKnown = (store: LocalLeanStore, ...s: Seat[]) => store.deps().rememberSeats!(s.map(({ seat, wallet }) => ({ seat, wallet })));
const pass = (store: LocalLeanStore, rpc: RpcCall) => ingestLean({ rpc, programs, sourceAddresses: [F.dex], deps: store.deps(), stopOnFetchError: true, skip: (s) => store.seen(s), onDecoded: (d, i) => store.markSeen(i.signature, i.slot) });
const rows = (store: LocalLeanStore) => store.trades({ limit: 50 }) as any[];
const addMarket = (store: LocalLeanStore) => store.deps().insertMarketRow({ slab_address: MARKET, status: "active" } as never);

describe("through the ingest and the store", () => {
  it("a close that does nothing gives no row and no mark; the next one reads the seat's account once", async () => {
    const store = new LocalLeanStore(":memory:"), idle = [response([call(settle(A))]), response([call(over(22, [A, B]))])];
    const c = chain([...idle, response([call(inLivePool(over(22, [LIVE])), inLivePool(vsPool(LIVE, false, 9n, 60_000_000n)))])], { [SEAT2]: { owner: F.liveSeat.owner, data: [F.liveSeat.data, "base64"] } });
    await pass(store, c.rpc);
    expect(rows(store).map((t) => [t.trader, t.is_liquidation])).toEqual([[WALLET2, true]]);
    expect(store.events({ kind: "unresolved_fill", limit: 5 })).toEqual([]);
    expect(c.reads).toHaveLength(1);
  });

  it("a seat account that names a wallet from which the seat's address does not come: that wallet gets no row", async () => {
    const lie = Buffer.from(F.liveSeat.data, "base64"); lie.set(new PublicKey(WALLET).toBytes(), 16);
    const t = response([call(inLivePool(over(22, [LIVE])), inLivePool(coreBroke(LIVE)))]), core = t.response.meta.innerInstructions[0].instructions[0];
    t.response.transaction.message.instructions = [{ ...core, stackHeight: 1 }]; t.response.meta.innerInstructions = [];
    const states: StateReader = (k) => (k === PFL2 ? { pre: portfolioIn(MARKET2, SEAT2, 500n), post: portfolioIn(MARKET2, SEAT2, 0n) } : k === MARKET2 ? { pre: marketBytes(), post: marketBytes() } : undefined);
    const found = async (data: string) => { const store = new LocalLeanStore(":memory:"); await ingestLean({ rpc: chain([t], { [SEAT2]: { owner: F.liveSeat.owner, data: [data, "base64"] } }).rpc, programs, sourceAddresses: [F.dex], deps: store.deps(), extraStates: async () => states }); return rows(store).map((x) => [x.trader, x.size]); };
    expect(await found(F.liveSeat.data)).toEqual([[WALLET2, "500"]]);
    expect(await found(lie.toString("base64"))).toEqual([[SEAT2, "500"]]); // the owner on the portfolio, as for any program address
  });

  it("a database with unresolved closes and a row under a seat: read again once, the volume is back and counted once, a second start does nothing", async () => {
    const store = new LocalLeanStore(":memory:");
    await addMarket(store);
    seatsKnown(store, A, B);
    const list = [response([call(settle(A), vsPool(A, false, 1_000_000n, 60_000_000n))]), response([call(over(22, [B]), vsPool(B, false, 1_000_000n, 60_000_000n))]), response([call(over(23, [A, B]), coreTrade([B.pfl, B.seat], [A.pfl, A.seat], 1_000_000n, 60_000_000n, [1, 1]))])];
    const at = new Date(BLOCK * 1000).toISOString();
    const event = (sig: string, kind: string, actor: string | null, detail: unknown) =>
      store.db.prepare("INSERT INTO lean_events VALUES (?,?,?,?,?,?,?,?,?,?,?)").run(sig, 0, 0, kind, MARKET, actor, null, null, 1, at, JSON.stringify({ kind, actor, detail }));
    [16, 22, 23].forEach((op, i) => { event(list[i].signature, "unresolved_fill", null, { op: "Trade", reason: `Core Trade under RiskController op ${op} with 1 data bytes / 11 accounts: not a known RC trade` }); store.markSeen(list[i].signature, list[i].response.slot); });
    // what Core Op 12 under CloseUnder wrote before: the seat as the trader. It cannot be sized again, so it stays, under the wallet
    event("broke", "liquidation", SEAT, {});
    store.db.prepare("INSERT INTO trades (tx_signature, leg_index, slab_address, trader, size, price, is_liquidation, row) VALUES ('broke',1000,?,?,'1',60,1,?)").run(MARKET, SEAT, JSON.stringify({ trader: SEAT }));
    // a CloseUnder with both kinds in it: its Core Op 12 has a row, its Core Trade had none. The row stays, and stays one
    store.db.prepare("INSERT INTO trades (tx_signature, leg_index, slab_address, trader, size, price, is_liquidation, row) VALUES (?,1000,?,?,'1',60,1,?)").run(list[1].signature, MARKET, B.wallet, JSON.stringify({ trader: B.wallet, was: "sized" }));
    store.setMeta("backfilled", "x"); store.setMeta("winddown_close_v2", "x");
    const data = new MarketData(store.db, {}, [], () => BLOCK * 1000 + 1000);
    const c = chain(list);
    const make = () => new Indexer({ store, rpc: c.rpc, programs, sources: [F.dex], pollMs: 1, market: { data, dex: F.dex } });
    expect((data.stats(true).markets[MARKET] as any).volume24hE6).toBeNull();
    const indexer = make();
    expect(indexer.behind).toBe(true);
    await indexer.pass();
    expect(store.events({ kind: "unresolved_fill", limit: 5 })).toEqual([]);
    expect(rows(store).filter((t) => t.tx_signature).map((t) => t.trader).sort()).toEqual([WALLET, B.wallet, B.wallet].sort());
    expect(store.trades({ trader: SEAT, limit: 5 })).toEqual([]);
    expect(store.trades({ trader: WALLET, limit: 9 })).toContainEqual({ trader: WALLET, kind: "trade" }); // the old liquidation row
    expect(rows(store).filter((t) => t.was === "sized")).toHaveLength(1);
    expect(data.stats(true).markets[MARKET]).toMatchObject({ volume24hE6: "180000000", trades24h: 3 });
    expect(store.rereadFastFills()).toBe(0);
    expect(make().behind).toBe(false);
  });

  /** a row and an event as an older decoder left them */
  const old = (store: LocalLeanStore, sig: string, kind: "liquidation" | "unresolved_fill", trader: string, pfl: string, detail: unknown, market = MARKET) => {
    const at = new Date(BLOCK * 1000).toISOString(), liq = kind === "liquidation";
    store.db.prepare("INSERT INTO lean_events VALUES (?,?,?,?,?,?,?,?,?,?,?)").run(sig, 0, liq ? 1 : 0, kind, market, liq ? trader : null, liq ? pfl : null, liq ? "500" : null, 1, at, JSON.stringify({ kind, actor: liq ? trader : null, detail }));
    if (liq) store.db.prepare("INSERT INTO trades (tx_signature, leg_index, slab_address, trader, side, size, price, is_liquidation, created_at, row) VALUES (?,1000,?,?,'long','500',60,1,?,?)").run(sig, market, trader, at, JSON.stringify({ trader, size: "500", price: 60, was: "sized" }));
  };
  const thin = { op: "Trade", reason: "Core Trade under RiskController op 22 with 1 data bytes / 13 accounts: not a known RC trade" };

  it.each([["the thin seat first", true], ["the broke seat first", false]] as const)("an old CloseUnder with a thin seat and a broke one that has its row, %s: read again, both have one row and nothing is unknown", async (_n, first) => {
    const store = new LocalLeanStore(":memory:"); await addMarket(store); seatsKnown(store, A, B);
    const seats = first ? [B, A] : [A, B], t = response([call(over(22, seats), ...seats.map((x) => (x === B ? vsPool(B, false, 1_000_000n, 60_000_000n) : coreBroke(A))))]);
    old(store, t.signature, "unresolved_fill", "", "", thin); old(store, t.signature, "liquidation", WALLET, PFL, { mode: "broke" }); store.markSeen(t.signature, t.response.slot);
    store.setMeta("backfilled", "x"); store.setMeta("winddown_close_v2", "x");
    const data = new MarketData(store.db, {}, [], () => BLOCK * 1000 + 1000), indexer = new Indexer({ store, rpc: chain([t]).rpc, programs, sources: [F.dex], pollMs: 1, market: { data, dex: F.dex } });
    await indexer.pass();
    expect(rows(store).map((x) => [x.trader, x.size]).sort()).toEqual([[WALLET, "500"], [B.wallet, "1000000"]].sort());
    expect(store.events({ kind: "unresolved_fill", limit: 5 })).toEqual([]);
    expect(store.events({ kind: "liquidation", limit: 5 })).toHaveLength(2);
    expect((data.stats(true).markets[MARKET] as any).trades24h).toBe(2);
  });

  it("a broke seat of the same call that has no row yet stays told as unknown, whoever else has one", async () => {
    const store = new LocalLeanStore(":memory:"); await addMarket(store); seatsKnown(store, A, B);
    const t = response([call(over(22, [B, A]), coreBroke(B), coreBroke(A))]); old(store, t.signature, "liquidation", WALLET, PFL, { mode: "broke" });
    await pass(store, chain([t]).rpc);
    expect(store.events({ kind: "unresolved_fill", limit: 5 })).toMatchObject([{ detail: { op: "Liquidate", portfolios: [B.pfl] } }]);
  });

  it("a Core Trade that cannot be read is told as unknown, also when the same portfolio has a stored liquidation in that transaction", async () => {
    const store = new LocalLeanStore(":memory:"); await addMarket(store); seatsKnown(store, A);
    const t = response([call(over(22, [A]), vsPool(A, true, 9n, 0n))]); old(store, t.signature, "liquidation", WALLET, PFL, { mode: "broke" });
    await pass(store, chain([t]).rpc);
    expect(store.events({ kind: "unresolved_fill", limit: 5 })).toMatchObject([{ detail: { op: "Trade", portfolios: [PFL, LP] } }]);
  });

  it("a forced close in a market that takes no fee: its fee is known, 0", async () => {
    const store = new LocalLeanStore(":memory:"); await addMarket(store); seatsKnown(store, A);
    const r = await pass(store, chain([response([call(over(22, [A]), vsPool(A, false, 9n, 60_000_000n))])], { [MARKET]: { owner: F.core, data: [Buffer.from(marketBytes()).toString("base64"), "base64"] } }).rpc);
    expect(store.events({ kind: "fill", limit: 5 })).toMatchObject([{ detail: { fee_atoms: "0" } }]);
    expect(r.unresolved).toEqual([]);
  });

  it("somebody's own Core Op 12 on a seat that a CloseUnder closes in the same transaction: the close has its row, what the other call did is told as unknown", async () => {
    const store = new LocalLeanStore(":memory:"); await addMarket(store); seatsKnown(store, A);
    const t = response([call(over(22, [A]), vsPool(A, false, 9n, 60_000_000n))]); t.response.transaction.message.instructions.push({ ...coreBroke(A), stackHeight: 1 });
    await pass(store, chain([t]).rpc);
    expect(rows(store).map((x) => [x.trader, x.size])).toEqual([[WALLET, "9"]]);
    expect(store.events({ kind: "unresolved_fill", limit: 5 })).toMatchObject([{ detail: { op: "Liquidate", portfolios: [PFL] } }]);
  });

  it("old rows under a seat whose wallet is learned only by the first pass: under the wallet after it, no second start is needed", async () => {
    const store = new LocalLeanStore(":memory:"), t = response([call(inLivePool(over(22, [LIVE])), inLivePool(vsPool(LIVE, false, 9n, 60_000_000n)))]);
    old(store, t.signature, "unresolved_fill", "", "", thin, MARKET2); store.markSeen(t.signature, t.response.slot); old(store, "older", "liquidation", SEAT2, PFL2, {}, MARKET2);
    store.setMeta("backfilled", "x"); store.setMeta("winddown_close_v2", "x");
    const data = new MarketData(store.db, {}, [], () => BLOCK * 1000 + 1000), indexer = new Indexer({ store, rpc: chain([t], { [SEAT2]: { owner: F.liveSeat.owner, data: [F.liveSeat.data, "base64"] } }).rpc, programs, sources: [F.dex], pollMs: 1, market: { data, dex: F.dex } });
    await indexer.pass();
    expect(rows(store).map((x) => [x.trader, x.size]).sort()).toEqual([[WALLET2, "500"], [WALLET2, "9"]]);
    expect(store.events({ actor: SEAT2, limit: 5 })).toEqual([]);
    expect(store.events({ actor: WALLET2, kind: "liquidation", limit: 5 })).toHaveLength(2);
  });

  it("a forced close counts in the fills of its portfolio, and does not make the market's other positions unknown", async () => {
    const store = new LocalLeanStore(":memory:");
    seatsKnown(store, A, B);
    const list = [response([call(settle(A), vsPool(A, true, 30n, 60_000_000n))]), response([call(over(22, [A]), vsPool(A, false, 10n, 60_000_000n))]), response([call(over(23, [A, B]), coreTrade([B.pfl, B.seat], [A.pfl, A.seat], 5n, 60_000_000n, [1, 1]))])];
    await pass(store, chain(list.slice(0, 2)).rpc);
    store.setMeta("backfilled", "x");
    const net = (pfl: string) => store.positionContext().netPosition(pfl, MARKET, { slot: list[2].response.slot + 1, signature: "z" });
    expect(net(PFL)).toBe(20n);
    await pass(store, chain(list).rpc);
    expect([net(PFL), net(B.pfl)]).toEqual([null, 5n]); // op 23: the long's sale has no row of its own, so its position is not read from fills; the short's is
  });
});

describe("a broke seat's liquidation that is found after a time without reads", () => {
  /** the node does not answer for 5 minutes (0.24 s a slot); the liquidation is in slot 900 of them. `prices`: [slot, mark] of the market; `reads`: the slots at which it is read */
  async function found(prices: [number, bigint][], reads: number[]) {
    const S0 = 500_000_000, store = new LocalLeanStore(":memory:"); let slot = S0;
    await addMarket(store); seatsKnown(store, A);
    const t = response([call(over(22, [A]), coreBroke(A))]); t.response.slot = S0 + 900; t.response.blockTime = BLOCK + 216;
    const now = () => BLOCK * 1000 + (slot - S0) * 240;
    const market = () => { const b = Buffer.from(marketBytes()), [at, mark] = prices.filter(([x]) => S0 + x <= slot).at(-1)!; b.writeBigUInt64LE(mark, RwMktOff.markPrice); b.writeBigUInt64LE(BigInt(S0 + at), RwMktOff.lastOracleSlot); return b; };
    const rpc: RpcCall = async (method, params) => {
      if (method === "getSignaturesForAddress") return slot > S0 + 900 && reads.at(-1) === slot - S0 ? [{ signature: t.signature, slot: t.response.slot, err: null }] : [];
      if (method === "getTransaction") return t.response;
      if (method === "getRecentPerformanceSamples") return [{ numSlots: 250, samplePeriodSecs: 60 }];
      if (method === "getMultipleAccounts") return { context: { slot }, value: (params[0] as string[]).map((k) => (k === MARKET ? { owner: F.core, data: [market().toString("base64"), "base64"] } : k === PFL ? { owner: F.core, data: [Buffer.from(portfolio(SEAT, slot > S0 + 900 ? 0n : 500n)).toString("base64"), "base64"] } : null)) };
      throw new Error(method);
    };
    const data = new MarketData(store.db, {}, [], now), indexer = new Indexer({ store, rpc, programs, sources: [F.dex], pollMs: 1, market: { data, dex: F.dex }, now });
    data.saveSnapshot(PFL, S0, portfolio(SEAT, 500n));
    for (const r of reads) { slot = S0 + r; await indexer.sample(); await indexer.pass(); }
    return { rows: rows(store).map((x) => [x.trader, x.side, x.size, x.price]), unknown: (store.events({ kind: "unresolved_fill", limit: 5 }) as unknown[]).length };
  }
  const moved: [number, bigint][] = [[0, 60_000_000n], [600, 50_000_000n], [1200, 40_000_000n]];
  const row = (px: number | null) => ({ rows: [[WALLET, "long", "500", px]], unknown: 0 }); // no price: the market's 24 h volume says unknown (slotTime.test.ts)
  it("prices came and went unseen: none, not the one from before and not the one of now", async () => { expect(await found(moved, [0, 1500])).toEqual(row(null)); });
  it("read 100 slots before it and 310 after: another price can have come in between, so none", async () => { expect(await found(moved, [0, 610, 800, 1210, 1500])).toEqual(row(null)); });
  it("a crank in the very slot of the close: nobody knows here which came first, so none", async () => { expect(await found([[0, 60_000_000n], [900, 50_000_000n]], [0, 890, 901, 1500])).toEqual(row(null)); });
  it("the market still stands at the price from before: that is the price", async () => { expect(await found(moved.slice(0, 1), [0, 1500])).toEqual(row(60)); });
  it("read right after it, before the next crank: the price of its own slot, though it is found later", async () => { expect(await found(moved, [0, 610, 905, 1210, 1500])).toEqual(row(50)); });
});

/** the service on an empty database, with the accounts of the chain. `late`: the next answer about portfolios is the one from a slot before, as the node says; `after`: what it answers at a close */
function service(owners: Seat[]) {
  const store = new LocalLeanStore(":memory:"), list: ReturnType<typeof response>[] = [], pos = new Map(owners.map((s) => [s.pfl, 0n])), node = { late: false, refuse: "", after: null as null | { slot: number; pos: Map<string, bigint> } }; let before = new Map(pos);
  const coder = (b: Uint8Array) => ({ owner: F.core, data: [Buffer.from(b).toString("base64"), "base64"] });
  const rpc: RpcCall = async (method, params) => {
    if (method === "getSignaturesForAddress") return [...list].reverse().map((t) => ({ signature: t.signature, slot: t.response.slot, err: null }));
    if (method === "getTransaction") { if (params[0] === node.refuse) throw new Error("no answer"); return list.find((t) => t.signature === params[0])!.response; }
    if (method !== "getMultipleAccounts") throw new Error(method);
    const k = params[0] as string[], old = node.late && !k.includes(MARKET), back = k.includes(MARKET) ? node.after : null; if (old) node.late = false;
    const of = (s: Seat) => { const q = (back?.pos ?? (old ? before : pos)).get(s.pfl)!; return portfolio(s.seat, q < 0n ? -q : q, q < 0n ? SIDE.SHORT : SIDE.LONG); };
    return { context: { slot: back?.slot ?? list.at(-1)!.response.slot - (old ? 1 : 0) }, value: k.map((x) => { const s = owners.find((o) => o.pfl === x); return x === MARKET ? coder(marketBytes()) : s ? coder(of(s)) : null; }) };
  };
  seatsKnown(store, ...owners);
  for (const s of owners) store.db.prepare("INSERT INTO lean_events VALUES (?,0,0,'portfolio_open',NULL,?,?,NULL,?,?,'{}')").run(`open${s.pfl}`, s.seat, s.pfl, F.live.response.slot - 1, new Date(BLOCK * 1000).toISOString());
  const indexer = new Indexer({ store, rpc, programs, sources: [F.dex], pollMs: 1, market: { data: new MarketData(store.db, {}, [], () => BLOCK * 1000 + 1000), dex: F.dex } });
  const land = (t: ReturnType<typeof response>, next: [Seat, bigint][]) => { before = new Map(pos); for (const [s, q] of next) pos.set(s.pfl, q); list.push(t); return t; };
  const trade = (s: Seat, by: bigint) => { const d = Buffer.alloc(24), q = by < 0n ? -by : by; d[0] = 1; d[1] = by > 0n ? 1 : 0; d.writeBigUInt64LE(q, 8); d.writeBigUInt64LE(60_000_000n, 16); return land(response([call({ accounts: [CFG, F.core, F.dex, MARKET, LP, PDA, s.pfl, s.seat, rec(s), "sys"], data: [...d] }, vsPool(s, by > 0n, q, 60_000_000n))]), [[s, pos.get(s.pfl)! + by]]); };
  const closes = (t: { signature: string }) => (store.db.prepare("SELECT trader, side, size FROM trades WHERE tx_signature=? ORDER BY leg_index").all(t.signature) as any[]).map((x) => [x.trader, x.side, x.size]);
  const told = (t: { signature: string }) => (store.db.prepare("SELECT row FROM lean_events WHERE kind='unresolved_fill' AND signature=?").all(t.signature) as any[]).map((x) => JSON.parse(x.row).detail.portfolios?.[0]);
  return { store, node, indexer, land, trade, closes, told };
}

describe("a node that answers from before a portfolio's last change", () => {
  it.each([[false], [true]])("two broke seats in one call while a new database reads its history the first time, late answer %s: each has one row or is told, none has two", async (late) => {
    const C = more(), s = service([A, C]);
    s.trade(C, 700n); const second = s.trade(A, 500n);
    s.node.refuse = second.signature; await s.indexer.pass(); s.node.refuse = ""; // the first read stops there: C's portfolio is known, A's is not
    const c = call(over(22, [A, C]), coreBroke(A), coreBroke(C)), t = response([c]); t.response.meta.logMessages = logsOf([c], [500n, 700n]) as never;
    s.land(t, [[A, 0n], [C, 0n]]); s.node.late = late;
    for (let i = 0; i < 3; i++) await s.indexer.pass(); // the end of the first full read opens the told ones again
    expect([s.closes(t), s.told(t)]).toEqual([[[C.wallet, "long", "700"]], [A.pfl]]);
  });

  it("a position that has just turned: the close after it has the side and the size of now, not those of the late answer", async () => {
    const s = service([A]); s.store.setMeta("backfilled", "x"); s.store.setMeta("winddown_close_v2", "x");
    s.trade(A, 500n); await s.indexer.pass();
    s.trade(A, -900n); s.node.late = true; await s.indexer.pass();
    const c = call(over(22, [A]), coreBroke(A)), t = s.land(response([c]), [[A, 0n]]); t.response.meta.logMessages = logsOf([c], [400n]) as never;
    await s.indexer.pass();
    expect([s.closes(t), s.told(t)]).toEqual([[[WALLET, "short", "400"]], []]);
  });

  it("somebody's own Core Op 12, the accounts after it read from a node that is behind the last fill too: told as unknown, no wrong size", async () => {
    const s = service([A]); s.store.setMeta("backfilled", "x"); s.store.setMeta("winddown_close_v2", "x");
    const first = s.trade(A, 300n); await s.indexer.pass(); s.trade(A, 200n); await s.indexer.pass();
    const t = response([call(settle(A), coreBroke(A))]); t.response.transaction.message.instructions = [{ ...coreBroke(A), stackHeight: 1 }]; t.response.meta.innerInstructions = [];
    s.land(t, [[A, 0n]]); s.node.after = { slot: first.response.slot, pos: new Map([[PFL, 300n]]) };
    await s.indexer.pass();
    expect([s.closes(t), s.told(t)]).toEqual([[], [PFL]]);
  });

  it("an older transaction that is read again does not make an answer from before the last change good", () => {
    const s = service([A]), touched = (slot: number) => (s.indexer as any).touched({ unresolved: [{ rowWritten: false, scope: { portfolios: [PFL] } }], events: [] }, slot);
    touched(9); touched(5);
    expect((s.indexer as any).dirty.get(PFL)).toBe(9);
  });

  it("such an answer is asked for again in the next pass", async () => {
    const s = service([A]); s.store.setMeta("backfilled", "x"); s.store.setMeta("winddown_close_v2", "x");
    s.trade(A, 500n); s.node.late = true; await s.indexer.pass();
    const snap = () => s.store.db.prepare("SELECT slot FROM pfl_snap WHERE portfolio=?").all(PFL).length;
    expect(snap()).toBe(0);
    await s.indexer.pass();
    expect(snap()).toBe(1);
  });
});

describe("a row's key comes from the call, not from which of the others could be read", () => {
  it.each([["through the pool", (s: Seat) => vsPool(s, false, 9n, 60_000_000n)], ["by Core Op 12", coreBroke]] as const)("%s: the second of two seats has the same keys whether the first one's wallet is known or not", (_n, how) => {
    const C = more(), t = built(call(over(22, [A, C]), how(A), how(C)), call(over(22, [B]), how(B)));
    const states: StateReader = (k) => { const s = [A, B, C].find((x) => x.pfl === k); return s ? { pre: portfolio(s.seat, 500n), post: portfolio(s.seat, 0n) } : k === MARKET ? { pre: marketBytes(), post: marketBytes() } : undefined; };
    const keys = (look: ReturnType<typeof lookup>) => { const d = decode(t, look, states); return [B, C].map((s) => [d.trades.filter((x) => x.trader === s.wallet).map((x) => x.leg_index), d.events.filter((e) => e.actor === s.wallet).map((e) => [e.kind, e.ix_index, e.inner_index])]); };
    const all = keys(lookup(A, B, C));
    expect(all.flat(2).length).toBeGreaterThan(3);
    expect(keys(lookup(B, C))).toEqual(all);
  });

  it("one Core Op 12 over two markets: two rows, each with its own key", () => {
    const two = (qty: bigint) => { const b = portfolio(SEAT, qty), l = RwPflOff.headerSize, st = RwPflOff.legStride; b.copyWithin(l + st, l, l + st); if (qty > 0n) b.set(new PublicKey(MARKET2).toBytes(), l + st + RwLegOff.market); return b; };
    const t = built(call({ accounts: ["w"], data: [99] })), one = { programId: F.core, accounts: [F.dex, PFL, MARKET, MARKET2], data: Uint8Array.from([12]), inner: [] }; t.instructions = [{ programId: F.riskController, accounts: ["w"], data: Uint8Array.from([99]), inner: [one] }] as never;
    const d = decode(t, lookup(A), (k) => (k === PFL ? { pre: two(500n), post: two(0n) } : k === MARKET || k === MARKET2 ? { pre: marketBytes(), post: marketBytes() } : undefined));
    expect(d.trades.map((x) => [x.slab_address, x.leg_index])).toEqual([[MARKET, 1000], [MARKET2, 1001]]);
    expect(new Set(d.events.filter((e) => e.kind === "liquidation").map((e) => `${e.ix_index} ${e.inner_index}`)).size).toBe(2);
  });

  it("a new database that learns a seat's wallet only after its first full read: both seats of the close have one row", async () => {
    const C = more(), s = service([A, C]), of = (x: Seat) => s.store.db.prepare("DELETE FROM seats WHERE seat=?").run(x.seat);
    s.trade(C, 700n); s.trade(A, 500n); of(A);
    const t = s.land(response([call(over(22, [A, C]), vsPool(A, false, 500n, 60_000_000n), vsPool(C, false, 700n, 60_000_000n))]), [[A, 0n], [C, 0n]]);
    await s.indexer.pass();
    expect(s.closes(t)).toEqual([[C.wallet, "long", "700"]]);
    seatsKnown(s.store, A);
    await s.indexer.pass(); await s.indexer.pass();
    expect([s.closes(t), s.told(t)]).toEqual([[[WALLET, "long", "500"], [C.wallet, "long", "700"]], []]);
  });

  it("several markets in one Core Trade, one without a price that can be read: the others keep their keys", () => {
    const d = Buffer.alloc(37); d[0] = 11; [[5n, 0n], [7n, 60_000_000n]].forEach(([q, p], i) => { d.writeBigUInt64LE(q, 3 + 18 * i); d.writeBigUInt64LE(p, 11 + 18 * i); });
    const t = built(call({ accounts: ["w"], data: [99] })); const one = { programId: F.core, accounts: [F.dex, A.pfl, B.pfl, A.wallet, B.wallet, MARKET, MARKET2], data: Uint8Array.from(d), inner: [] }; t.instructions = [one, { ...one }] as never;
    const legs = (states: StateReader) => decode(t, lookup(), states).trades.map((x) => [x.slab_address, x.leg_index]);
    expect(legs((k) => (k === MARKET ? { pre: marketBytes(), post: marketBytes() } : undefined))).toEqual([[MARKET, 0], [MARKET2, 1], [MARKET, 2], [MARKET2, 3]]);
    expect(legs(none)).toEqual([[MARKET2, 1], [MARKET2, 3]]);
  });
});
