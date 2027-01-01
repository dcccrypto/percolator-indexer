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
import type { PositionContext, StateReader } from "../../src/lean/types.js";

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

/** the validator's rule (Agave LogCollector, 10,000 bytes): a line that does not fit is dropped, a later shorter one is kept, and the first drop leaves one marker */
const validatorLog = (lines: string[]) => { let n = 0, cut = false; return lines.flatMap((x) => { if (n + x.length < 10_000) { n += x.length; return [x]; } if (cut) return []; cut = true; return ["Log truncated"]; }); };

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
const decode = (t: ReturnType<typeof built>, look = lookup(A, B), states: StateReader = none, ctx?: PositionContext) => decodeLeanTransaction(t, programs, states, ctx, look);
/** what a store answers from its record: who opened the portfolios */
const record = (owner = SEAT): PositionContext => ({ ownsAccount: () => true, ownerOfPortfolio: () => owner, windDownSlot: () => 1, netPosition: () => null, marketOfLauncherRecord: () => null });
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
  it("a seat that owes more than it has goes by Core Op 12: the row names the wallet, not the seat, and has the size of the controller's line; no side and no price, whatever a node shows of its accounts", () => {
    for (const states of [none, brokeStates(SEAT, PFL)]) {
      const d = decode(built(call(over(22, [A]), coreBroke(A))), lookup(A), states, record());
      expect(d.trades).toMatchObject([{ trader: WALLET, side: null, size: "500", price: null, is_liquidation: true }]);
      expect(d.events.find((e) => e.kind === "liquidation")).toMatchObject({ actor: WALLET, subject: PFL, amount: "500", detail: { via: "CloseUnder", seat: SEAT } });
      expect(open(d)).toEqual([]);
    }
  });
  it("each seat has the contracts that the controller names for this portfolio", () => {
    const c = call(over(22, [B, A]), coreBroke(B), coreBroke(A)), t = built(c); t.logs = logsOf([c], [7n, 315n]);
    expect(decode(t, lookup(A, B)).trades.map((x) => [x.trader, x.size])).toEqual([[B.wallet, "7"], [WALLET, "315"]]);
  });
  it("a log that was cut before the controller's line (somebody else's lines fill it first), or without it, or with another portfolio's: the size is not known, and that is told", () => {
    const t = built(call(over(22, [A]), coreBroke(A)));
    for (const logs of [[`Program ${F.riskController} invoke [1]`, `Program ${F.core} invoke [2]`, "Log truncated"], null, logsOf([call(over(22, [B]), coreBroke(B))]), logsOf([call(over(22, [A]), coreBroke(A))]).filter((x) => !x.startsWith("Program log"))]) {
      t.logs = logs;
      const d = decode(t, lookup(A), brokeStates(SEAT, PFL), record());
      expect(d.trades).toMatchObject([{ trader: WALLET, side: null, size: null, is_liquidation: true }]);
      expect(open(d)).toMatchObject([{ op: "Liquidate", reason: "the log is cut before the controller's line with the size, or missing", unknown: ["size"], scope: { slab: MARKET, portfolios: [PFL] } }]);
    }
  });
  it("somebody fills the log and writes a line like the controller's behind the cut: what stands behind \"Log truncated\" is nobody's, what stands before it is certain", () => {
    const own = key(), c = call(over(22, [B, A]), coreBroke(B), coreBroke(A)), t = built(c), at = t.instructions[0]; t.instructions = [{ ...at, programId: own, inner: [] }, at, { ...at, programId: own, inner: [] }];
    const mine = (...text: string[]) => [`Program ${own} invoke [1]`, ...text, `Program ${own} success`], room = (n: number) => 10_000 - n - mine("Program log: ").join("").length;
    const sizes = (left: number) => { t.logs = validatorLog([...mine(`Program log: ${"x".repeat(room(left))}`), ...logsOf([c], [1_259_259n, 700n]), ...mine(line(B.pfl, 9n), line(PFL, 9n), line(PFL, 9n))]); return decode(t).trades.map((x) => [x.trader, x.size]); };
    const seen = new Set<string>(); for (let left = 0; left < 900; left += 3) seen.add(JSON.stringify(sizes(left)));
    expect([...seen].sort()).toEqual([[null, null], ["1259259", null], ["1259259", "700"]].map(([b, a]) => JSON.stringify([[B.wallet, b], [WALLET, a]])).sort());
    sizes(300); expect(t.logs!.slice(t.logs!.indexOf("Log truncated")).filter((x) => x.startsWith("Program log: 0xac")).length).toBeGreaterThan(0); // the row is about something: the runtime does keep such lines
  });
  it("two broke seats in one call whose portfolio addresses begin with the same 8 bytes: each has its own size", () => {
    const like = new PublicKey(PFL).toBytes(); like[20] ^= 1; const T: Seat = { ...B, pfl: new PublicKey(like).toBase58() }, c = call(over(22, [T, A]), coreBroke(T), coreBroke(A)), t = built(c); t.logs = logsOf([c], [7n, 315n]);
    expect(decode(t, lookup(A, T), none, record()).trades.map((x) => [x.trader, x.size])).toEqual([[T.wallet, "7"], [WALLET, "315"]]);
  });
  it("Core Op 12 of a seat whose wallet is not known: no row, and the seat account is asked for", () => {
    const d = decode(built(call(over(22, [A]), coreBroke(A))), () => null, none, record());
    expect(d.trades).toEqual([]);
    expect(open(d)).toMatchObject([{ op: "Liquidate", seat: { address: SEAT, rcProgram: F.riskController } }]);
  });
  it("anybody's own Core Op 12 on a seat's portfolio has no row and is told; the dead-leg clear in a wind-down names the wallet", () => {
    const t = built(call(over(22, [A]), coreBroke(A)));
    t.instructions = [{ ...t.instructions[0].inner[0], stackHeight: 1, inner: [] }];
    // the call names no wallet and Core logs nothing: whatever a node shows or the record says of the portfolio
    for (const ctx of [record(), undefined]) {
      const d = decode(t, lookup(A), brokeStates(SEAT, PFL), ctx);
      expect([d.trades, d.events.filter((e) => e.kind === "liquidation")]).toEqual([[], []]);
      expect(open(d)).toMatchObject([{ op: "Liquidate", unknown: ["row"], scope: { slab: MARKET, portfolios: [PFL] } }]);
    }
    t.instructions = [{ programId: F.core, accounts: [MARKET, PFL], data: Uint8Array.from([13]), stackHeight: 1, inner: [] }];
    const clear = decodeLeanTransaction(t, programs, brokeStates(SEAT, PFL), record(), lookup(A));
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
    const t = response([call(inLivePool(over(22, [LIVE])), inLivePool(coreBroke(LIVE)))]);
    const found = async (data: string) => { const store = new LocalLeanStore(":memory:"); await ingestLean({ rpc: chain([t], { [SEAT2]: { owner: F.liveSeat.owner, data: [data, "base64"] } }).rpc, programs, sourceAddresses: [F.dex], deps: { ...store.deps(), positionContext: record(SEAT2) } }); return [rows(store).map((x) => x.trader), (store.events({ kind: "unresolved_fill", limit: 9 }) as any[]).map((e) => e.detail.unknown)]; };
    expect(await found(F.liveSeat.data)).toEqual([[WALLET2], []]);
    expect(await found(lie.toString("base64"))).toEqual([[], [["row"]]]);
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
    // what Core Op 12 under CloseUnder wrote before: the seat as the trader. Its transaction is not read again, so it stays, under the wallet
    event("broke", "liquidation", SEAT, {});
    store.db.prepare("INSERT INTO trades (tx_signature, leg_index, slab_address, trader, size, price, is_liquidation, row) VALUES ('broke',1000,?,?,'1',60,1,?)").run(MARKET, SEAT, JSON.stringify({ trader: SEAT }));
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

  it.each([["the thin seat first", true], ["the broke seat first", false]] as const)("an old CloseUnder with a thin seat and a broke one that has its row, %s: read again, both have one row, and the broke one's is as the rule says", async (_n, first) => {
    const store = new LocalLeanStore(":memory:"); await addMarket(store); seatsKnown(store, A, B);
    const seats = first ? [B, A] : [A, B], t = response([call(over(22, seats), ...seats.map((x) => (x === B ? vsPool(B, false, 1_000_000n, 60_000_000n) : coreBroke(A))))]);
    old(store, t.signature, "unresolved_fill", "", "", thin); old(store, t.signature, "liquidation", WALLET, PFL, { mode: "broke" }); store.markSeen(t.signature, t.response.slot);
    store.setMeta("backfilled", "x"); store.setMeta("winddown_close_v2", "x");
    const data = new MarketData(store.db, {}, [], () => BLOCK * 1000 + 1000), indexer = new Indexer({ store, rpc: chain([t]).rpc, programs, sources: [F.dex], pollMs: 1, market: { data, dex: F.dex } });
    await indexer.pass();
    expect(rows(store).map((x) => [x.trader, x.size]).sort()).toEqual([[WALLET, "500"], [B.wallet, "1000000"]].sort());
    expect(rows(store).filter((x) => x.was === "sized")).toEqual([]); expect(rows(store).find((x) => x.trader === WALLET)).toMatchObject({ side: null, price: null });
    expect(store.events({ kind: "unresolved_fill", limit: 5 })).toEqual([]);
    expect(store.events({ kind: "liquidation", limit: 5 })).toHaveLength(2);
    await indexer.pass();
    expect(rows(store)).toHaveLength(2);
  });

  it("a broke seat whose wallet is not known is told, whoever else of the call has a row", async () => {
    const store = new LocalLeanStore(":memory:"); await addMarket(store); seatsKnown(store, A);
    await ingestLean({ rpc: chain([response([call(over(22, [B, A]), coreBroke(B), coreBroke(A))])]).rpc, programs, sourceAddresses: [F.dex], deps: { ...store.deps(), positionContext: record() }, headState: false });
    expect(rows(store).map((x) => [x.trader, x.side, x.size])).toEqual([[WALLET, null, "500"]]);
    expect(store.events({ kind: "unresolved_fill", limit: 5 })).toMatchObject([{ detail: { op: "Liquidate", portfolios: [B.pfl], unknown: ["row"] } }]);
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

/** the service on an empty database */
function service(owners: Seat[], env: Record<string, string> = {}) {
  const store = new LocalLeanStore(":memory:"), list: ReturnType<typeof response>[] = [], node = { refuse: "", older: [] as string[], blocks: false };
  const rpc: RpcCall = async (method, params) => {
    if (method === "getSignaturesForAddress") return [...[...list].reverse().map((t) => ({ signature: t.signature, slot: t.response.slot, err: null })), ...node.older.map((signature) => ({ signature, slot: 1, err: null }))].slice((params[1] as any)?.before ? 1e9 : 0, (params[1] as any)?.limit ?? 1000);
    if (method === "getTransaction") { if (params[0] === node.refuse) throw new Error("no answer"); return list.find((t) => t.signature === params[0])!.response; }
    if (method === "getMultipleAccounts") return { context: { slot: list.at(-1)!.response.slot }, value: (params[0] as string[]).map((x) => (x === MARKET ? { owner: F.core, data: [Buffer.from(marketBytes()).toString("base64"), "base64"] } : null)) };
    // a finalized chain, only where a test asks for one: the openings in the slot before the first listed transaction, then one transaction to a block
    const chain = [{ slot: F.live.response.slot - 1, sigs: owners.map((s) => `open${s.pfl}`) }, ...list.map((t) => ({ slot: t.response.slot, sigs: [t.signature] }))];
    if (node.blocks && method === "getBlocks") return chain.map((b) => b.slot).filter((s) => s >= (params[0] as number) && s <= (params[1] as number));
    if (node.blocks && method === "getBlock") { const at = chain.findIndex((b) => b.slot === params[0]); return { parentSlot: at > 0 ? chain[at - 1].slot : 0, signatures: chain[at].sigs }; }
    throw new Error(method);
  };
  seatsKnown(store, ...owners);
  for (const s of owners) store.db.prepare("INSERT INTO lean_events VALUES (?,0,0,'portfolio_open',NULL,?,?,NULL,?,?,'{}')").run(`open${s.pfl}`, s.seat, s.pfl, F.live.response.slot - 1, new Date(BLOCK * 1000).toISOString());
  const indexer = new Indexer({ store, rpc, programs, sources: [F.dex], pollMs: 1, env, market: { data: new MarketData(store.db, {}, [], () => BLOCK * 1000 + 1000), dex: F.dex } });
  const land = (t: ReturnType<typeof response>) => { list.push(t); return t; };
  const trade = (s: Seat, by: bigint) => { const d = Buffer.alloc(24), q = by < 0n ? -by : by; d[0] = 1; d[1] = by > 0n ? 1 : 0; d.writeBigUInt64LE(q, 8); d.writeBigUInt64LE(60_000_000n, 16); return land(response([call({ accounts: [CFG, F.core, F.dex, MARKET, LP, PDA, s.pfl, s.seat, rec(s), "sys"], data: [...d] }, vsPool(s, by > 0n, q, 60_000_000n))])); };
  const broke = (sizes: [Seat, bigint][]) => { const c = call(over(22, sizes.map(([s]) => s)), ...sizes.map(([s]) => coreBroke(s))), t = response([c]); t.response.meta.logMessages = logsOf([c], sizes.map(([, q]) => q)) as never; return land(t); };
  const closes = (t: { signature: string }) => (store.db.prepare("SELECT trader, side, size FROM trades WHERE tx_signature=? ORDER BY leg_index").all(t.signature) as any[]).map((x) => [x.trader, x.side, x.size]);
  const told = (t: { signature: string }) => (store.db.prepare("SELECT row FROM lean_events WHERE kind='unresolved_fill' AND signature=?").all(t.signature) as any[]).map((x) => JSON.parse(x.row).detail).map((d) => [d.portfolios?.[0], d.unknown]);
  return { store, node, list, rpc, indexer, land, trade, broke, closes, told };
}
/** the same service with a complete file */
const running = (...owners: Seat[]) => complete(service(owners));
const complete = (s: ReturnType<typeof service>) => { s.store.setMeta("backfilled", "x"); s.store.setMeta("winddown_close_v2", "x"); return s; };

describe("a broke seat's close through the service", () => {
  /** somebody's own call to Core */
  const direct = (s: ReturnType<typeof running>, accounts: string[], data: ArrayLike<number>) => { const t = response([call(settle(A), coreBroke(A))]); t.response.transaction.message.instructions = [{ ...ix(F.core, accounts, data), stackHeight: 1 }]; t.response.meta.innerInstructions = []; return s.land(t); };
  const ask = (q: bigint) => { const d = Buffer.alloc(9); d[0] = 15; d.writeBigUInt64LE(q, 1); return d; };
  const stats = (s: ReturnType<typeof running>) => new MarketData(s.store.db, {}, [], () => BLOCK * 1000 + 1000);

  it("the same row in a new file, in a complete one, when it is read ahead of older transactions, and when it is read twice", async () => {
    for (const s of [service([A]), running(A)]) {
      s.trade(A, 500n); const t = s.broke([[A, 500n]]), of = () => s.store.db.prepare("SELECT rowid r, row FROM trades WHERE tx_signature=?").all(t.signature);
      await s.indexer.pass([F.dex], true); const was = of();
      expect([s.closes(t), s.told(t)]).toEqual([[[WALLET, null, "500"]], []]);
      await s.indexer.pass(); await s.indexer.pass(); s.store.db.prepare("DELETE FROM seen WHERE signature=?").run(t.signature); s.indexer.behind = true; await s.indexer.pass();
      expect(of()).toEqual(was); // the very row: a client of the stream gets it once
    }
  });
  it("it is no trade: the 24 h volume, the count and the candle's volume are those of the trades, whatever is not known of the closes", async () => {
    const s = running(A, B); await addMarket(s.store); await s.indexer.sample(); s.trade(A, 500n); s.broke([[A, 500n]]);
    const cut = s.broke([[B, 70n]]); cut.response.meta.logMessages = ["Log truncated"] as never; // no size
    direct(s, [F.dex, PFL, MARKET], [12]); direct(s, [F.dex, PFL, B.pfl, B.seat, MARKET], ask(200n)); // no row
    direct(s, [F.dex, PFL, MARKET, MARKET2], [12]); direct(s, [F.dex, key(), MARKET], [12]); direct(s, [F.dex, key(), B.pfl, B.seat, MARKET], ask(200n)); direct(s, [F.dex, PFL, B.pfl, B.seat, MARKET, MARKET2], ask(200n)); // no row, so somebody could make every market's volume unknown with one call
    await s.indexer.pass();
    expect(s.store.db.prepare("SELECT COUNT(*) c FROM trades WHERE is_liquidation=1 AND side IS NULL AND price IS NULL").get()).toEqual({ c: 2 });
    expect(s.list.map((t) => s.told(t).map(([, u]) => u))).toEqual([[], [], [["size"]], ...Array(6).fill([["row"]])]);
    expect(stats(s).stats(true).markets[MARKET]).toMatchObject({ trades24h: 1, volume24hE6: "30000" });
    s.store.db.prepare("INSERT INTO candles_1m (market,t,first_ms,o,h,l,c,o_slot,c_slot) VALUES (?1,?2,?2,1,1,1,1,1,1)").run(MARKET, Math.floor(BLOCK / 60) * 60_000);
    expect(stats(s).candles(MARKET, 3600, undefined, true).map((c) => c.v)).toEqual(["30000"]);
    s.land(response([call(settle(B), vsPool(B, true, 9n, 0n))])); await s.indexer.pass(); // a trade that cannot be read is another matter
    expect(stats(s).stats(true).markets[MARKET]).toMatchObject({ trades24h: null, volume24hE6: null });
  });
  it("a liquidation through the pool is a trade and counts", async () => {
    const s = running(A); await addMarket(s.store); await s.indexer.sample(); s.trade(A, 500n); s.land(response([call(over(22, [A]), vsPool(A, false, 500n, 60_000_000n))])); await s.indexer.pass();
    expect(stats(s).stats(true).markets[MARKET]).toMatchObject({ trades24h: 2, volume24hE6: "60000" });
  });
  it("somebody's own Core Op 12 beside a CloseUnder of the same seat: one row, the CloseUnder's; the other call is told", async () => {
    const s = running(A); const t = s.broke([[A, 500n]]); t.response.transaction.message.instructions.push({ ...coreBroke(A), stackHeight: 1 }); await s.indexer.pass();
    expect([s.closes(t), s.told(t)]).toEqual([[[WALLET, null, "500"]], [[PFL, ["row"]]]]);
  });
  it("a close that is read again: the row of the thin seat beside it is not written anew, and its fee stays known", async () => {
    const s = running(A, B); s.trade(A, 500n); s.trade(B, 70n); const t = s.land(response([call(over(22, [B, A]), vsPool(B, false, 70n, 60_000_000n), coreBroke(A))]));
    await s.indexer.sample(); await s.indexer.pass(); const thin = () => s.store.db.prepare("SELECT rowid r FROM trades WHERE tx_signature=? AND trader=?").all(t.signature, B.wallet);
    expect((s.store.events({ kind: "fill", limit: 9 }) as any[]).find((e) => e.signature === t.signature)).toMatchObject({ detail: { fee_atoms: "0" } });
    const was = thin(); s.trade(A, 9n); await s.indexer.pass(); s.store.db.prepare("DELETE FROM seen WHERE signature=?").run(t.signature); await s.indexer.pass();
    expect([s.closes(t).length, thin()]).toEqual([2, was]);
  });
  /** somebody opens this portfolio address (again): in the slot before `t`, or in its own */
  const reopen = (s: ReturnType<typeof running>, owner: string, t?: { response: { slot: number } }) => s.store.deps().insertLeanEvents!([{ signature: `again${owner}`, ix_index: 0, inner_index: 0, kind: "portfolio_open", slab_address: null, actor: owner, subject: PFL, amount: null, slot: t?.response.slot ?? F.live.response.slot, block_time: null, detail: {} }] as any);
  it.each([["Core Op 12", [12], [F.dex, PFL, MARKET]], ["a takeover", ask(200n), [F.dex, PFL, "taker", "owner", MARKET]]] as const)("%s that somebody sends themselves: never a row, told with market and portfolio, whoever opened the portfolio, in every reading order", async (_n, data, accounts) => {
    for (const s of [service([A, B]), running(A, B)]) for (const again of [false, true]) {
      if (again) await reopen(s, B.seat);
      const t = direct(s, [...accounts], data); await s.indexer.pass([F.dex], true); await s.indexer.pass(); await s.indexer.pass();
      expect([s.closes(t), s.told(t)]).toEqual([[], [[PFL, ["row"]]]]);
      expect(s.store.db.prepare("SELECT kind, slab_address m, actor FROM lean_events WHERE kind IN ('liquidation','unresolved_fill') AND signature=?").all(t.signature)).toEqual([{ kind: "unresolved_fill", m: MARKET, actor: null }]);
    }
  });
  it("a row of it that an earlier decoder wrote goes when the transaction is read again", async () => {
    const s = running(A), t = direct(s, [F.dex, PFL, MARKET], [12]);
    s.store.db.prepare("INSERT INTO trades (tx_signature, leg_index, slab_address, trader, side, size, price, is_liquidation, row) VALUES (?,1000,?,?,NULL,NULL,NULL,1,'{}')").run(t.signature, MARKET, WALLET);
    s.store.db.prepare("INSERT INTO lean_events VALUES (?,0,1000000,'liquidation',?,?,?,NULL,1,NULL,'{\"detail\":{\"leg_index\":1000}}')").run(t.signature, MARKET, WALLET, PFL);
    await s.indexer.pass(); expect([s.closes(t), s.told(t), s.store.events({ kind: "liquidation", limit: 5 })]).toEqual([[], [[PFL, ["row"]]], []]);
  });
  const LOGS = ["whole", "cut", "none"] as const;
  it.each(LOGS.flatMap((a) => LOGS.map((b) => [a, b] as const)))("a node that answers twice about one close, its log %s and then %s: the size stands as soon as one of them proves it; row, event and what is told say the same", async (a, b) => {
    for (const order of ["ahead, then the pass", "twice in a new file", "twice in a complete one"]) {
      const s = order === "twice in a new file" ? service([A]) : running(A); s.trade(A, 500n); if (order !== "twice in a new file") await s.indexer.pass();
      const t = s.broke([[A, 500n]]), whole = t.response.meta.logMessages as unknown as string[], log = (x: typeof a) => { t.response.meta.logMessages = (x === "whole" ? whole : x === "cut" ? ["Log truncated", ...whole] : null) as never; };
      const now = () => ({ rows: s.closes(t), told: s.told(t), event: (s.store.db.prepare("SELECT amount, actor FROM lean_events WHERE kind='liquidation' AND signature=?").all(t.signature) as any[]).map((e) => [e.actor, e.amount]) });
      const is = (size: string | null) => ({ rows: [[WALLET, null, size]], told: size === null ? [[PFL, ["size"]]] : [], event: [[WALLET, size]] });
      const id = () => s.store.db.prepare("SELECT rowid r FROM trades WHERE tx_signature=?").all(t.signature);
      log(a); await s.indexer.pass([F.dex], order.startsWith("ahead")); expect([order, now()]).toEqual([order, is(a === "whole" ? "500" : null)]);
      const was = id(); log(b); if (!order.startsWith("ahead")) { s.store.db.prepare("DELETE FROM seen WHERE signature=?").run(t.signature); s.indexer.behind = true; }
      await s.indexer.pass(); const end = is(a === "whole" || b === "whole" ? "500" : null); expect([order, now()]).toEqual([order, end]);
      expect(id()).toEqual(was); // the very row, also with its size
      await s.indexer.pass(); await s.indexer.pass(); expect([order, now()]).toEqual([order, end]);
    }
  });
  it("two broke seats in one call, only the second one's line behind the cut at first: each has its own size in the end", async () => {
    const s = running(A, B), t = s.broke([[A, 500n], [B, 70n]]), whole = t.response.meta.logMessages as unknown as string[], cut = [...whole]; cut.splice(cut.indexOf(line(B.pfl, 70n)), 1, "Log truncated"); t.response.meta.logMessages = cut as never;
    await s.indexer.pass([F.dex], true); expect([s.closes(t), s.told(t)]).toEqual([[[WALLET, null, "500"], [B.wallet, null, null]], [[B.pfl, ["size"]]]]);
    t.response.meta.logMessages = whole as never; await s.indexer.pass(); expect([s.closes(t), s.told(t)]).toEqual([[[WALLET, null, "500"], [B.wallet, null, "70"]], []]);
  });
  /** a dead leg of A's portfolio, cleared by Core Op 13 after a purchase of 500 */
  const cleared = async () => {
    const s = running(A); s.trade(A, 500n); await s.indexer.pass(); for (const kind of ["market_created", "market_winddown"]) s.store.db.prepare("INSERT INTO lean_events VALUES ('w',0,0,?,?,NULL,NULL,NULL,1,NULL,'{}')").run(kind, MARKET);
    return { ...s, clear: () => direct(s, [MARKET, PFL], [13]), owner: () => (s.store.events({ kind: "dead_leg_cleared", limit: 5 }) as any[]).map((e) => e.actor), pass: (peek = false) => s.indexer.pass([F.dex, MARKET], peek) };
  };
  it("a dead-leg clear of a portfolio address that two owners have opened: the event names nobody and there is no row, whichever opening comes when", async () => {
    const one = await cleared(), t1 = one.clear(); await one.pass(); expect([one.closes(t1), one.owner()]).toEqual([[[WALLET, "short", "500"]], [WALLET]]);
    await reopen(one, SEAT); expect([one.closes(t1).length, one.owner()]).toEqual([1, [WALLET]]); // the same owner again
    for (const when of ["before", "in its slot", "late", "late, in its slot"]) {
      const s = await cleared(); if (when === "before") await reopen(s, B.seat); const t = s.clear(); if (when === "in its slot") await reopen(s, B.seat, t);
      await s.pass(); if (when.startsWith("late")) await reopen(s, B.seat, when === "late" ? undefined : t);
      expect([when, s.closes(t), s.owner()]).toEqual([when, [], [null]]);
    }
    const s = await cleared(), t = s.clear(); await s.pass(); await reopen(s, B.seat, { response: { slot: t.response.slot + 1 } }); expect([s.closes(t).length, s.owner()]).toEqual([1, [WALLET]]); // opened by another only after it
  });
  it("a dead-leg clear read ahead, or with a transaction given up on: nobody's, until the pass comes to it with the whole record", async () => {
    const s = await cleared(), t = s.clear(); await s.pass(true); expect([s.closes(t), s.owner()]).toEqual([[], [null]]); await s.pass(); expect([s.closes(t), s.owner()]).toEqual([[[WALLET, "short", "500"]], [WALLET]]);
    const row = () => s.store.db.prepare("SELECT rowid r FROM trades WHERE tx_signature=?").all(t.signature), was = row(); s.store.deleteMeta("winddown_close_v2"); s.store.startReread(); // a second reading that was broken off
    s.store.db.prepare("INSERT INTO lean_events VALUES ('w',0,0,'market_winddown',?,NULL,NULL,NULL,1,NULL,'{}')").run(MARKET); // written by hand, so nothing reads it again
    (s.indexer as any).peeked.clear(); await s.pass(true); expect(row()).toEqual(was); s.indexer.behind = true; await s.pass(); expect([row(), s.closes(t), s.owner()]).toEqual([was, [[WALLET, "short", "500"]], [WALLET]]); // the very row
    const g = await cleared(), u = g.clear(); g.store.setMeta("skipped:x", "gone"); await g.pass(); expect([g.closes(u), g.owner()]).toEqual([[], [null]]);
  });
  /** the purchase of 500 and then those of `sizes`, then the clear; the chain answers for its blocks */
  const held = async (...sizes: bigint[]) => {
    const s = await cleared(); for (const q of sizes) s.trade(A, q); const t = s.clear(); await s.indexer.pass(); s.node.blocks = true;
    const passes = async (n: number, i = s.indexer) => { for (let k = 0; k < n; k++) await i.pass(); };
    /** the chain gives up the block of the last purchase */
    const giveUp = () => { const gone = s.list.splice(s.list.findIndex((x) => x.signature === t.signature) - 1, 1)[0].signature; return () => s.store.seen(gone) || (s.store.db.prepare("SELECT COUNT(*) n FROM trades WHERE tx_signature=?").get(gone) as { n: number }).n > 0; };
    return { ...s, t, passes, giveUp };
  };
  it("a dead-leg clear after one of its purchases is removed with its block: the size is worked out again, in the same row", async () => {
    const s = await held(70n), row = () => s.store.db.prepare("SELECT rowid r FROM trades WHERE tx_signature=?").all(s.t.signature), was = row();
    expect(s.closes(s.t)).toEqual([[WALLET, "short", "570"]]);
    const there = s.giveUp(); await s.passes(3);
    expect([there(), s.closes(s.t), row()]).toEqual([false, [[WALLET, "short", "500"]], was]);
  });
  it("a dead-leg clear after its only purchase is removed with its block: the row goes", async () => {
    const s = await held(); expect(s.closes(s.t)).toEqual([[WALLET, "short", "500"]]);
    const there = s.giveUp(); await s.passes(3);
    expect([there(), s.closes(s.t)]).toEqual([false, []]);
  });
  it("a dead-leg clear and a restart right after the removal: the next start works it out", async () => {
    const s = await held(70n), there = s.giveUp(); await s.passes(1);
    expect(there()).toBe(false);
    const again = new Indexer({ store: s.store, rpc: s.rpc, programs, sources: [F.dex], pollMs: 1 });
    expect(again.behind).toBe(true);
    await s.passes(2, again);
    expect(s.closes(s.t)).toEqual([[WALLET, "short", "500"]]);
  });
  it("a dead-leg clear read ahead of older transactions: its size is not taken from a record that is behind", async () => {
    const s = running(A); s.trade(A, 500n); await s.indexer.pass(); for (const kind of ["market_created", "market_winddown"]) s.store.db.prepare("INSERT INTO lean_events VALUES ('w',0,0,?,?,NULL,NULL,NULL,1,NULL,'{}')").run(kind, MARKET);
    s.trade(A, -200n); const older = s.list.pop()!, t = direct(s, [MARKET, PFL], [13]); await s.indexer.pass([F.dex, MARKET], true);
    expect([s.closes(t), s.store.events({ kind: "dead_leg_cleared", limit: 5 })]).toMatchObject([[], [{ subject: PFL }]]);
    s.list.splice(1, 0, older); await s.indexer.pass([F.dex, MARKET]);
    expect(s.closes(t)).toEqual([[WALLET, "short", "300"]]); // the sale of 300
  });
});

describe("a row's key comes from the call, not from which of the others could be read", () => {
  it.each([["through the pool", (s: Seat) => vsPool(s, false, 9n, 60_000_000n)], ["by Core Op 12", coreBroke]] as const)("%s: the second of two seats has the same keys whether the first one's wallet is known or not", (_n, how) => {
    const C = more(), t = built(call(over(22, [A, C]), how(A), how(C)), call(over(22, [B]), how(B)));
    const keys = (look: ReturnType<typeof lookup>) => { const d = decode(t, look, none, record()); return [B, C].map((s) => [d.trades.filter((x) => x.trader === s.wallet).map((x) => x.leg_index), d.events.filter((e) => e.actor === s.wallet).map((e) => [e.kind, e.ix_index, e.inner_index])]); };
    const all = keys(lookup(A, B, C));
    expect(all.flat(2).length).toBeGreaterThan(3);
    expect(keys(lookup(B, C))).toEqual(all);
  });

  it("one Core Op 12 over two markets: nothing says in which of them it closed a position, so it has no row and is told once", () => {
    const t = built(call({ accounts: ["w"], data: [99] })), one = { programId: F.core, accounts: [F.dex, PFL, MARKET, MARKET2], data: Uint8Array.from([12]), inner: [] }; t.instructions = [{ programId: F.riskController, accounts: ["w"], data: Uint8Array.from([99]), inner: [one] }] as never;
    const d = decode(t, lookup(A), brokeStates(SEAT, PFL), record());
    expect([d.trades, open(d).map((u) => u.scope)]).toEqual([[], [{ slab: null, portfolios: [PFL] }]]);
  });

  it("13 Core Op 12 of 8 markets each before a CloseUnder with 8 broke seats: every close has its own key", () => {
    const seats = [A, B, more(), more(), more(), more(), more(), more()], c = call(over(22, seats), ...seats.map(coreBroke)), t = built(c);
    const wide = Array.from({ length: 13 }, () => ({ programId: F.core, accounts: [F.dex, key(), ...Array.from({ length: 8 }, () => MARKET2)], data: Uint8Array.from([12]), inner: [] }));
    t.instructions = [...wide, ...t.instructions, { ...t.instructions[0] }] as never; t.logs = [...wide.flatMap(() => [`Program ${F.core} invoke [1]`, `Program ${F.core} success`]), ...logsOf([c, c])];
    const d = decode(t, lookup(...seats), none, record());
    expect([new Set(d.trades.map((x) => x.leg_index)).size, new Set(d.events.filter((e) => e.kind === "liquidation").map((e) => `${e.ix_index} ${e.inner_index}`)).size]).toEqual([16, 16]);
  });

  it("a new database that learns a seat's wallet only after its first full read: both seats of the close have one row", async () => {
    const C = more(), s = service([A, C]), of = (x: Seat) => s.store.db.prepare("DELETE FROM seats WHERE seat=?").run(x.seat);
    s.trade(C, 700n); s.trade(A, 500n); of(A);
    const t = s.land(response([call(over(22, [A, C]), vsPool(A, false, 500n, 60_000_000n), vsPool(C, false, 700n, 60_000_000n))]));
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
