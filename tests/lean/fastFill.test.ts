/**
 * RiskController op 14 FastFill (percolator-lean Companions/PoolOrders.lean): every order through a seat. Recorded devnet transactions (fixtures/fastfill-devnet.json): a wallet opens its seat,
 * buys, closes and has closed the seat since; `live` is a fill of another seat that is still open, with its account. The other cases are those transactions with one thing changed.
 */
import { readFileSync, mkdtempSync } from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { PublicKey } from "@solana/web3.js";
import { describe, expect, it } from "vitest";
import { createApi } from "../../src/lean/api.js";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { ingestLean, programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";
import type { LeanTx } from "../../src/lean/types.js";

process.env.NETWORK ??= "devnet";
const F = JSON.parse(readFileSync(new URL("./fixtures/fastfill-devnet.json", import.meta.url), "utf8"));
process.env.PROGRAM_ID ??= F.core;
const programs = programsFromJson({ core: F.core, riskController: F.riskController, dex: F.dex, coreRules: "rewrite-v1" });
const WALLET = "GgyG8D76fvRi2EgDemaNPeAgJ3aA3GrZBZVMWLPHye2D", SEAT = "6y7P9KJEGBx8BfnpGNBng8QrH1kWLk5y4rtX2QXNf1gA", PFL = "G8NBkT94uCbSSZpWDtVw7jHTrMRyDuqWnMYTWr72psiv", POOL = "2m3TbS4VXPRttJtmQ85rNrWGbmJtEPPisjeW6kNq7TEZ";
const MARKET = "B7bPBXx5dKbm9HGMukBhjVzKDcA3EesXDvEq4FtQ5qU1", LIVE_WALLET = "2pqzC18muEHPDieMzEbFekEub8cYEki9MikfXwSuL1si", LIVE_SEAT = F.liveSeat.address as string;
type Name = "open" | "buy" | "sell" | "live";
const tx = (n: Name): LeanTx => leanTxFromParsed(F[n].signature, structuredClone(F[n].response));
const none = () => undefined;
const known = (s: string) => (s === SEAT ? WALLET : null);
const decode = (t: LeanTx, lookup: (s: string) => string | null = known) => decodeLeanTransaction(t, programs, none, undefined, lookup);
const rc = (t: LeanTx) => t.instructions.find((i) => i.programId === F.riskController)!;
const put = (b: Uint8Array, at: number, v: bigint) => new DataView(b.buffer, b.byteOffset, b.byteLength).setBigUint64(at, v, true);
const get = (b: Uint8Array, at: number) => new DataView(b.buffer, b.byteOffset, b.byteLength).getBigUint64(at, true);
const changed = (n: Name, f: (t: LeanTx) => void) => { const t = tx(n); f(t); return t; };
const ORDER = 112; // where the 96-byte order starts in the Ed25519 instruction
const EVT = "Program log: 0xaa, ";
const refused = (t: LeanTx, why: RegExp, lookup = known) => {
  const d = decode(t, lookup);
  expect(d.trades).toEqual([]);
  expect(d.events.filter((e) => e.kind === "fill" || e.kind === "rc_drain")).toEqual([]);
  expect(d.unresolved.filter((u) => !u.rowWritten).map((u) => u.reason)).toEqual([expect.stringMatching(why)]);
  expect(d.events.filter((e) => e.kind === "unresolved_fill")).toHaveLength(1);
};

/** the recorded transactions as a chain; `seatAccounts` = what getMultipleAccounts answers */
function chain(names: Name[], o: { accounts?: Record<string, unknown>; slot?: () => number; fail?: () => boolean } = {}) {
  const reads: string[][] = [], others: string[] = [];
  const list = names.map((n) => F[n]);
  const rpc: RpcCall = async (method, params) => {
    if (method === "getSignaturesForAddress") return [...list].reverse().filter((t) => t.response.transaction.message.accountKeys.some((k: any) => k.pubkey === params[0])).map((t) => ({ signature: t.signature, slot: t.response.slot, err: null }));
    if (method === "getTransaction") return list.find((t) => t.signature === params[0])!.response;
    if (method === "getMultipleAccounts") {
      const keys = params[0] as string[];
      if (keys.includes(SEAT) || keys.includes(LIVE_SEAT)) { reads.push(keys); if (o.fail?.()) throw new Error("429"); } else others.push(...keys);
      return { context: { slot: o.slot?.() ?? 999_999_999 }, value: keys.map((k) => o.accounts?.[k] ?? null) };
    }
    throw new Error(method);
  };
  return { rpc, reads, others };
}
const liveAccount = { [LIVE_SEAT]: { owner: F.liveSeat.owner, data: [F.liveSeat.data, "base64"] } };
const pass = (store: LocalLeanStore, rpc: RpcCall) => ingestLean({ rpc, programs, sourceAddresses: [F.dex], deps: store.deps(), stopOnFetchError: true, skip: (s) => store.seen(s), onDecoded: (d, i) => store.markSeen(i.signature, i.slot) });
const rows = (store: LocalLeanStore, trader?: string) => store.trades({ trader, limit: 50 }) as any[];

describe("a FastFill is the wallet's trade, at the Core call's size, price and side", () => {
  it("a taker buys", () => {
    const d = decode(tx("buy"));
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0]).toMatchObject({ trader: WALLET, side: "long", size: "1180758", price: 68.43058, slab_address: MARKET, is_liquidation: false });
    const fill = d.events.find((e) => e.kind === "fill")!;
    expect(fill).toMatchObject({ actor: WALLET, subject: PFL, amount: "1180758" });
    expect(fill.detail).toMatchObject({ via: "FastFill", seat: SEAT, rc_cfg: POOL, taker_buys: true, long_portfolio: PFL, taker_portfolio: PFL, exec_price_e6: "68430580", order_number: String(0x1fff482e0000), reduce_only: false, requested_qty: "1180758", covered_exit: false, evt_fill_seen: true,
      evt_gate: { w_after: "1180758", n_cap: String(0x2d1326), rc_long: "1180758", rc_short: "0" } });
    expect(d.unresolved.filter((u) => !u.rowWritten)).toEqual([]);
  });
  it("a taker sells (closes: the size is what was sent to Core, not the order's)", () => {
    const d = decode(tx("sell"));
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0]).toMatchObject({ trader: WALLET, side: "short", size: "1771137", price: 67.727414 });
    const x = d.events.find((e) => e.kind === "fill")!.detail as any;
    expect(x).toMatchObject({ taker_buys: false, short_portfolio: PFL, taker_portfolio: PFL, reduce_only: true, covered_exit: true, order_number: String(0x1fff482e0002) });
    expect(BigInt(x.requested_qty)).toBeGreaterThanOrEqual(1_771_137n);
  });
  it("is not an RC Drain (op 14 of the older controller), and its log line has a name", () => {
    const d = decode(tx("buy"));
    expect(d.events.filter((e) => e.kind === "rc_drain")).toEqual([]);
    expect(d.events.filter((e) => e.kind === "risk_controller_event").map((e) => e.detail.event)).toEqual(["EVT_FILL", "EVT_ORDER"]);
  });
  it("a truncated log takes away the check, not the fill", () => {
    const d = decode(changed("buy", (t) => { t.logs = [...t.logs!.slice(0, 4), "Log truncated"]; }));
    expect(d.trades[0]).toMatchObject({ trader: WALLET, size: "1180758", price: 68.43058 });
    expect(d.events.find((e) => e.kind === "fill")!.detail).toMatchObject({ evt_fill_seen: false, covered_exit: null });
  });
});

describe("whose seat it is", () => {
  it("a wallet that signs its order itself needs no other source", () => {
    const t = changed("buy", (x) => { x.instructions[0].data.set(new PublicKey(WALLET).toBytes(), 16); });
    expect(decode(t, () => null).trades[0]).toMatchObject({ trader: WALLET });
  });
  it("not known: no row, a reason, and the seat to read; the seat never stands in for the wallet", () => {
    refused(tx("buy"), new RegExp(`the wallet of seat ${SEAT} is not known`), () => null);
    expect(decode(tx("buy"), () => null).unresolved[0].seat).toEqual({ address: SEAT, rcProgram: F.riskController });
  });
  it("a wrong answer is not believed: the seat's address must derive from the wallet", () => {
    for (const wrong of [LIVE_WALLET, SEAT, "not a key"]) refused(tx("buy"), /is not known/, () => wrong);
  });
  it("OpenSeat names both, and the withdrawal and the other ops of the wallet too", () => {
    expect(decode(tx("open"), () => null).seats).toEqual([{ seat: SEAT, wallet: WALLET }]);
    for (const [op, accounts] of [[12, [SEAT, POOL, WALLET]], [13, [POOL, SEAT, WALLET]], [19, [SEAT, POOL, WALLET]], [18, [POOL, "a", "b", "c", "d", "e", "f", SEAT, "g", WALLET]]] as [number, string[]][]) {
      const t = changed("open", (x) => { const i = rc(x); i.accounts = accounts; i.data = Uint8Array.from([op, 0, 0, 0, 0, 0, 0, 0, 0]); x.instructions = [i]; });
      expect(decode(t, () => null).seats, `op ${op}`).toEqual([{ seat: SEAT, wallet: WALLET }]);
    }
    // the key that acts may be a trading key: that is nobody's wallet
    expect(decode(changed("open", (x) => { const i = rc(x); i.accounts = [SEAT, POOL, LIVE_WALLET]; i.data = Uint8Array.from([20]); x.instructions = [i]; }), () => null).seats).toEqual([]);
  });
  it("a seat opened in the same transaction as its fill", () => {
    const t = changed("buy", (x) => { x.logs = null; x.instructions.push(tx("open").instructions[7]); });
    expect(decode(t, () => null).trades.map((r) => r.trader)).toEqual([WALLET]);
  });
  it("a second seat in the transaction changes nothing: each has its own wallet", () => {
    const t = changed("live", (x) => { x.logs = null; x.instructions.push(tx("open").instructions[7]); });
    const d = decode(t, (s) => (s === LIVE_SEAT ? LIVE_WALLET : null));
    expect(d.trades.map((r) => r.trader)).toEqual([LIVE_WALLET]);
    expect(d.seats).toEqual(expect.arrayContaining([{ seat: SEAT, wallet: WALLET }, { seat: LIVE_SEAT, wallet: LIVE_WALLET }]));
  });
  it("two FastFills in one transaction: only the signed order's is a fill (the controller reads one order, at index 0)", () => {
    const t = changed("buy", (x) => { x.logs = null; x.instructions.push(rc(tx("live")) as never); });
    const d = decode(t, (s) => (s === LIVE_SEAT ? LIVE_WALLET : known(s)));
    expect(d.trades.map((r) => r.trader)).toEqual([WALLET]);
    expect(d.unresolved.filter((u) => !u.rowWritten).map((u) => u.reason)).toEqual([expect.stringMatching(/signed order is for seat/)]);
  });
});

describe("what does not agree is refused", () => {
  const core = (t: LeanTx) => rc(t).inner[0];
  const ed = (t: LeanTx) => t.instructions[0].data;
  const evt = (t: LeanTx, w: (x: string[]) => void) => { t.logs = t.logs!.map((l) => { if (!l.startsWith(EVT)) return l; const x = l.slice("Program log: ".length).split(", "); w(x); return `Program log: ${x.join(", ")}`; }); };
  const cases: [string, Name, (t: LeanTx) => void, RegExp][] = [
    ["data of another length", "buy", (t) => { rc(t).data = rc(t).data.slice(0, 47); }, /FastFill with 47 data bytes .* not a known RC trade/],
    ["too few accounts", "buy", (t) => { rc(t).accounts = rc(t).accounts.slice(0, 15); }, /15 accounts .* not a known RC trade/],
    ["EVT_ORDER price", "buy", (t) => evt(t, (x) => { x[2] = "0x4142af5"; }), /^EVT_ORDER/],
    ["EVT_ORDER size", "buy", (t) => evt(t, (x) => { x[3] = "0x120457"; }), /^EVT_ORDER/],
    ["EVT_ORDER number", "buy", (t) => evt(t, (x) => { x[1] = "0x1"; }), /^EVT_ORDER/],
    ["no EVT_ORDER in a whole log", "buy", (t) => { t.logs = t.logs!.filter((l) => !l.startsWith(EVT)); }, /0 EVT_ORDER lines/],
    ["two EVT_ORDER lines", "buy", (t) => { t.logs = t.logs!.flatMap((l) => (l.startsWith(EVT) ? [l, l] : [l])); }, /2 EVT_ORDER lines/],
    ["Core size", "buy", (t) => put(core(t).data, 3, 1_180_757n), /^signed order/],
    ["Core price beyond the order's worst", "buy", (t) => put(core(t).data, 11, get(ed(t), ORDER + 56) + 1n), /^signed order/],
    ["Core price below a seller's worst", "sell", (t) => { put(ed(t), ORDER + 56, 67_727_415n); }, /^signed order/],
    ["Core price within the worst, but not the logged one", "sell", (t) => put(core(t).data, 11, 67_727_415n), /^EVT_ORDER/],
    ["Core price 0", "sell", (t) => put(core(t).data, 11, 0n), /^the Core call does not match/],
    ["Core size 0", "sell", (t) => put(core(t).data, 3, 0n), /^the Core call does not match/],
    ["the order's side", "buy", (t) => put(ed(t), ORDER + 64, 0n), /^signed order/],
    ["reduce-only on one side only", "buy", (t) => put(ed(t), ORDER + 64, 3n), /^signed order/],
    ["reduce-only in the order, not in the sale sent to Core", "sell", (t) => { core(t).data[2] = 0; }, /^signed order/],
    ["more than a reduce-only order asked for", "sell", (t) => put(ed(t), ORDER + 48, 1_771_136n), /^signed order/],
    ["another seat's order", "buy", (t) => ed(t).set(new PublicKey(LIVE_SEAT).toBytes(), ORDER + 8), /signed order is for seat/],
    ["no signed order", "buy", (t) => { t.instructions[0].programId = "11111111111111111111111111111111"; t.logs = null; }, /without a signed order/],
    ["an order of another form", "buy", (t) => { ed(t)[ORDER] ^= 1; }, /without a signed order/],
    ["key or message elsewhere", "buy", (t) => { ed(t)[6] ^= 1; }, /without a signed order/],
    ["the signature's offsets", "buy", (t) => { ed(t)[10] ^= 1; }, /without a signed order/],
    ["another market", "buy", (t) => { core(t).accounts[5] = LIVE_SEAT; }, /^the Core call does not match/],
    ["another owner on the taker's side", "buy", (t) => { core(t).accounts[3] = LIVE_SEAT; }, /^the Core call does not match/],
    ["another owner on the pool's side", "buy", (t) => { core(t).accounts[4] = LIVE_SEAT; }, /^the Core call does not match/],
    ["another pool portfolio", "buy", (t) => { core(t).accounts[2] = LIVE_SEAT; }, /^the Core call does not match/],
    ["another taker portfolio", "sell", (t) => { core(t).accounts[2] = LIVE_SEAT; }, /^the Core call does not match/],
  ];
  it.each(cases)("%s", (_n, name, f, why) => refused(changed(name, f), why));
  it("a FastFill of another dex is nobody's trade here", () => {
    const d = decode(changed("buy", (t) => { rc(t).accounts[2] = LIVE_SEAT; core(t).accounts[0] = LIVE_SEAT; }));
    expect(d.trades).toEqual([]);
    expect(d.foreignDex).toBe(2);
    expect(d.events).toEqual([]);
  });
});

describe("the other ops of the controller", () => {
  const cfg = POOL, lp = LIVE_SEAT, pda = "HRW6VSznZeJzQgP9K52bJHTwZ7zmc4j3TCL5mQe4qJX1";
  it("op 1 Trade as before: the signer is the trader", () => {
    const t = changed("buy", (x) => {
      const i = rc(x), c = i.inner[0];
      i.accounts = [cfg, F.core, F.dex, MARKET, lp, pda, PFL, WALLET, "rec", "sys"];
      i.data = new Uint8Array(24); i.data.set([1, 1]); put(i.data, 8, 1_180_758n); put(i.data, 16, 70_000_000n);
      c.accounts = [F.dex, PFL, lp, WALLET, pda, MARKET];
      x.instructions = [i]; x.logs = null;
    });
    const d = decode(t, () => null);
    expect(d.trades[0]).toMatchObject({ trader: WALLET, side: "long", size: "1180758", price: 68.43058 });
    expect(d.events.find((e) => e.kind === "fill")!.detail).toMatchObject({ via: "RiskController", requested_qty: "1180758", limit_px_e6: "70000000", reduce_only: false });
  });
  it("op 13 is SeatWithdraw: not a Split, and not another dex's", () => {
    for (const p of [programs, { ...programs, dex: undefined }]) {
      const t = changed("open", (x) => { const i = rc(x); i.accounts = [POOL, SEAT, WALLET, F.core, F.dex, PFL, "t", "m", "v", "p", MARKET]; i.data = Uint8Array.from([13, ...new Array(15).fill(0)]); i.inner = []; x.instructions = [i]; x.logs = null; });
      const d = decodeLeanTransaction(t, p, none);
      expect([d.foreignDex, d.events.map((e) => e.kind)]).toEqual([0, []]);
    }
  });
});

describe("through the ingest and the store", () => {
  it("open, buy, close, seat closed since: both fills under the wallet, no account read, and /lean/trades?trader= has them", async () => {
    const store = new LocalLeanStore(":memory:"), { rpc, reads } = chain(["open", "buy", "sell"]);
    const r = await pass(store, rpc);
    expect(r.fetchErrors).toEqual([]);
    expect(reads).toEqual([]);
    const api = createApi({ store, data: null, indexer: { lastPass: 1, lastSlot: 1, passes: 1, lastErr: "", behind: false, socket: null, complete: () => true, staleMs: 1, requestsLastMinute: () => 0 }, coreRules: "rewrite-v1", corsOrigins: null });
    const srv = http.createServer(api);
    await new Promise<void>((ok) => srv.listen(0, "127.0.0.1", () => ok()));
    const of = async (trader: string) => ((await (await fetch(`http://127.0.0.1:${(srv.address() as { port: number }).port}/lean/trades?trader=${trader}`)).json()) as { trades: any[] }).trades;
    expect((await of(WALLET)).map((t) => [t.side, t.size, t.price, t.trader, t.slab_address, t.kind])).toEqual([["short", "1771137", 67.727414, WALLET, MARKET, "trade"], ["long", "1180758", 68.43058, WALLET, MARKET, "trade"]]);
    expect(await of(SEAT)).toEqual([]);
    srv.close();
    expect(store.events({ kind: "unresolved_fill", limit: 5 })).toEqual([]);
  });

  it("the wallet is remembered in the database for later passes, and a second run over the same chain writes the same rows", async () => {
    const run = async (steps: Name[][]) => {
      const store = new LocalLeanStore(path.join(mkdtempSync(path.join(os.tmpdir(), "ff-")), "x.sqlite"));
      for (const s of steps) { const c = chain(s); await pass(store, c.rpc); expect(c.reads).toEqual([]); }
      return JSON.stringify(["trades", "lean_events", "seats", "seen"].map((t) => store.db.prepare(`SELECT * FROM ${t} ORDER BY 1, 2`).all()));
    };
    const a = await run([["open"], ["open", "buy"], ["open", "buy", "sell"]]);
    expect(a).toContain(WALLET);
    expect(await run([["open", "buy", "sell"]])).toBe(a);
  });

  it("history that starts after the seat was opened: the account is read once, then the database knows", async () => {
    const store = new LocalLeanStore(":memory:"), c = chain(["live"], { accounts: liveAccount });
    await pass(store, c.rpc);
    expect(c.reads).toEqual([[LIVE_SEAT]]);
    expect(c.others).toEqual([rc(tx("live")).accounts[3]]); // the market, for the fee: as for a fill whose wallet was known at once
    expect(rows(store).map((t) => t.trader)).toEqual([LIVE_WALLET]);
    expect(store.deps().walletOfSeat!(LIVE_SEAT)).toBe(LIVE_WALLET);
    store.db.exec("DELETE FROM seen");
    await pass(store, c.rpc);
    expect(c.reads).toHaveLength(1);
  });

  it("a seat account that is not one (other program, size or magic) names nobody", async () => {
    const b = Buffer.from(F.liveSeat.data, "base64"), magic = Buffer.from(b); magic[0] ^= 1;
    for (const acc of [{ owner: F.core, data: [F.liveSeat.data, "base64"] }, { owner: F.riskController, data: [magic.toString("base64"), "base64"] }, { owner: F.riskController, data: [b.subarray(0, 319).toString("base64"), "base64"] }]) {
      const store = new LocalLeanStore(":memory:"), c = chain(["live"], { accounts: { [LIVE_SEAT]: acc } });
      await pass(store, c.rpc);
      expect(rows(store)).toEqual([]);
      expect(store.events({ kind: "unresolved_fill", limit: 5 })).toHaveLength(1);
    }
  });

  it("closed since and never seen open: two fills, one read, no row, two markers with the reason", async () => {
    const store = new LocalLeanStore(":memory:"), c = chain(["buy", "sell"]);
    const r = await pass(store, c.rpc);
    expect(c.reads).toEqual([[SEAT]]);
    expect(r.fetchErrors).toEqual([]);
    expect(rows(store)).toEqual([]);
    const marks = store.events({ kind: "unresolved_fill", limit: 5 }) as any[];
    expect(marks.map((m) => m.slab_address)).toEqual([MARKET, MARKET]);
    for (const m of marks) { expect(m.detail.reason).toContain(`wallet of seat ${SEAT} is not known`); expect(m.detail.portfolios).toContain(PFL); }
  });

  it("a read that fails, or comes from an endpoint behind the fill, is tried again: nothing is given up", async () => {
    let fail = true, slot = F.live.response.slot - 1;
    const store = new LocalLeanStore(":memory:");
    for (const [o, error] of [[{ fail: () => fail }, "429"], [{ slot: () => slot }, "before the fill"]] as const) {
      const c = chain(["live"], o);
      const r = await pass(store, c.rpc);
      expect(r.fetchErrors[0].error).toContain(error);
      expect([store.seen(F.live.signature), rows(store).length, store.events({ limit: 9 }).length, c.reads.length]).toEqual([false, 0, 0, 1]);
    }
    fail = false; slot = F.live.response.slot;
    await pass(store, chain(["live"], { accounts: liveAccount, slot: () => slot }).rpc);
    expect(rows(store)[0].trader).toBe(LIVE_WALLET);
  });
  it("no account at the slot of the fill is an answer: the seat is closed", async () => {
    const store = new LocalLeanStore(":memory:");
    expect((await pass(store, chain(["live"], { slot: () => F.live.response.slot }).rpc)).fetchErrors).toEqual([]);
    expect([store.seen(F.live.signature), rows(store).length, store.events({ kind: "unresolved_fill", limit: 9 }).length]).toEqual([true, 0, 1]);
  });
  it("without a stop at the first error, a failed read is not asked again in the same pass, and no fill of that seat is written off", async () => {
    const store = new LocalLeanStore(":memory:"), c = chain(["buy", "sell"], { fail: () => true });
    const r = await ingestLean({ rpc: c.rpc, programs, sourceAddresses: [F.dex], deps: store.deps() });
    expect(c.reads).toHaveLength(1);
    expect(r.fetchErrors).toHaveLength(2);
    expect(store.events({ limit: 9 })).toEqual([]);
  });
  it("a dry run learns the seats of its own pass", async () => {
    const got: string[] = [], c = chain(["open", "buy"]);
    await ingestLean({ rpc: c.rpc, programs, sourceAddresses: [F.dex], dry: true, onDecoded: (d) => got.push(...d.trades.map((t) => t.trader)) });
    expect([got, c.reads]).toEqual([[WALLET], []]);
  });
});

describe("a database that an older decoder wrote", () => {
  const event = (s: LocalLeanStore, n: Name, kind: string, detail: unknown, o: { ix?: number; inner?: number; subject?: string; actor?: string } = {}) =>
    s.db.prepare("INSERT INTO lean_events VALUES (?,?,?,?,?,?,?,?,?,?,?)").run(F[n].signature, o.ix ?? 2, o.inner ?? 0, kind, MARKET, o.actor ?? null, o.subject ?? null, null, F[n].response.slot, null, JSON.stringify({ kind, detail }));
  it("its refused fills, false drains and fills under the seat are read again by the first pass; then nothing is left to do", async () => {
    const store = new LocalLeanStore(":memory:");
    event(store, "open", "portfolio_open", {}, { ix: 7, subject: PFL, actor: SEAT });
    event(store, "buy", "unresolved_fill", { op: "Trade", reason: "Core Trade under RiskController op 14 with 48 data bytes / 16 accounts: not a known RC trade", portfolios: [PFL, "lp"] });
    event(store, "buy", "rc_drain", {}, { inner: -1 });
    // the emergency patch of 25 Dec: a wallet it did not know stayed the seat
    event(store, "sell", "fill", { via: "FastFill", seat: SEAT, taker_portfolio: PFL, fill_ordinal: 0 }, { ix: 4, subject: PFL, actor: SEAT });
    store.db.prepare("INSERT INTO trades (tx_signature, leg_index, slab_address, trader, row) VALUES (?,0,?,?,?)").run(F.sell.signature, MARKET, SEAT, "{}");
    for (const n of ["open", "buy", "sell"] as const) store.markSeen(F[n].signature, F[n].response.slot);
    store.markSeen("other", 0); // in no listing, so not one that a pass must find
    store.setMeta("backfilled", "x"); store.setMeta("winddown_close_v2", "x");
    const c = chain(["open", "buy", "sell"]);
    const make = () => new Indexer({ store, rpc: c.rpc, programs, sources: [F.dex], pollMs: 1, market: { data: new MarketData(store.db, {}, [], Date.now), dex: F.dex } });
    const indexer = make();
    expect(indexer.behind).toBe(true); // a full pass, which reads under the signatures that are seen
    expect([store.seen("other"), store.seen(F.buy.signature)]).toEqual([true, false]);
    await indexer.pass();
    expect(c.reads).toEqual([]);
    expect(rows(store).map((t) => t.trader)).toEqual([WALLET, WALLET]);
    expect(store.events({ kind: "rc_drain", limit: 5 })).toEqual([]);
    expect(store.events({ kind: "unresolved_fill", limit: 5 })).toEqual([]);
    expect(store.rereadFastFills()).toBe(0);
    expect(make().behind).toBe(false);
  });
});
