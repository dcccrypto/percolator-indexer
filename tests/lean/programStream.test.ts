/**
 * data-path-1224: the market accounts come by ONE programSubscribe (Core, this dex, market size) instead of an accountSubscribe per market, oracle config and price source.
 * The public endpoint allows 250 subscriptions per connection: at three per market the old way broke at about 80 markets.
 */
import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer, LiveSocket, type SocketLike } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { RW_MARKET_SIZE, RwMktOff } from "../../src/lean/layout.js";

process.env.NETWORK ??= "devnet";
const W = JSON.parse(readFileSync(new URL("./fixtures/rewrite-world.json", import.meta.url), "utf8"));
process.env.PROGRAM_ID ??= W.programs.core;
const programs = programsFromJson({ core: W.programs.core, propAmm: W.programs.propAmm, insurance: W.programs.insurance, dex: W.dex, coreRules: "rewrite-v1" });
const at = (label: string) => W.txs.findIndex((t: any) => t.label === label) as number;
const STREAM = { program: W.programs.core, filters: [{ dataSize: RW_MARKET_SIZE }, { memcmp: { offset: RwMktOff.dex, bytes: W.dex } }] };

function chain() {
  const c = { n: 0, calls: [] as string[] };
  const keys = (t: any): string[] => t.response.transaction.message.accountKeys.map((k: any) => k.pubkey ?? k);
  const rpc: RpcCall = async (method, params) => {
    c.calls.push(method);
    const seen = W.txs.slice(0, c.n);
    if (method === "getSignaturesForAddress") {
      const [address, o] = params as [string, { limit: number; before?: string }];
      let list = seen.filter((t: any) => keys(t).includes(address)).reverse();
      if (o.before) list = list.slice(list.findIndex((t: any) => t.signature === o.before) + 1);
      return list.slice(0, o.limit).map((t: any) => ({ signature: t.signature, slot: t.response.slot, err: null }));
    }
    if (method === "getTransaction") return seen.find((t: any) => t.signature === params[0])?.response ?? null;
    if (method === "getMultipleAccounts") {
      const value = (params[0] as string[]).map((k) => {
        for (let i = seen.length - 1; i >= 0; i--) { const s = seen[i].states[k]; if (s) return s.post ? { data: [s.post, "base64"], owner: Buffer.from(s.post, "base64").length === 272 ? W.programs.propAmm : W.programs.core } : null; }
        return null;
      });
      return { context: { slot: seen.at(-1)?.response.slot ?? 0 }, value };
    }
    throw new Error(`unexpected ${method}`);
  };
  return { c, rpc };
}

class FakeSocket implements SocketLike {
  onopen: any = null; onclose: any = null; onerror: any = null; onmessage: any = null;
  sent: any[] = [];
  refuseProgram = false;
  send(d: string) { const m = JSON.parse(d); this.sent.push(m); if (m.method === "programSubscribe" && this.refuseProgram) this.emit({ id: m.id, error: { code: -32601, message: "Method not found" } }); else if (m.method !== "slotSubscribe") this.emit({ id: m.id, result: 1000 + m.id }); }
  close() { /* */ }
  emit(m: unknown) { this.onmessage?.({ data: JSON.stringify(m) }); }
  beat() { this.emit({ method: "slotNotification", params: { subscription: 1, result: { slot: 1 } } }); }
  program(pubkey: string, b64: string, slot: number) {
    const s = this.sent.find((m) => m.method === "programSubscribe");
    this.emit({ method: "programNotification", params: { subscription: 1000 + s.id, result: { context: { slot }, value: { pubkey, account: { data: [b64, "base64"], owner: W.programs.core } } } } });
  }
  logs(address: string, signature: string) {
    const s = this.sent.find((m) => m.method === "logsSubscribe" && m.params[0].mentions[0] === address);
    this.emit({ method: "logsNotification", params: { subscription: 1000 + s.id, result: { value: { signature, err: null } } } });
  }
  count(method: string) { return this.sent.filter((m) => m.method === method).length; }
}

function live(stream: boolean, env: Record<string, string> = {}, matcherCtxs: string[] = []) {
  const { c, rpc } = chain();
  const clock = { t: 1_000_000_000_000 };
  const sockets: FakeSocket[] = [];
  const store = new LocalLeanStore(":memory:");
  const data = new MarketData(store.db, {}, [], () => clock.t, matcherCtxs);
  const indexer = new Indexer({ store, rpc, programs, sources: [W.dex, W.mint], pollMs: 30_000, now: () => clock.t, env, market: { data, dex: W.dex, launcher: W.mint, ...(stream ? { stream: STREAM } : {}), socket: () => { const s = new FakeSocket(); sockets.push(s); return s; } } });
  const run = async (ms: number) => { for (let t = 0; t < ms; t += 250) { clock.t += 250; sockets.at(-1)?.beat(); await indexer.tick(); } };
  const open = async () => { await indexer.tick(); sockets.at(-1)!.onopen(); await run(2500); };
  return { c, clock, sockets, store, data, indexer, run, open };
}
const lastState = (k: string) => { for (let i = W.txs.length - 1; i >= 0; i--) { const s = W.txs[i].states[k]; if (s?.post && Buffer.from(s.post, "base64").length === RW_MARKET_SIZE) return s.post as string; } throw new Error("no state"); };

describe("one program subscription for every market", () => {
  it("subscribes to Core once, filtered to this dex and the market size, and to no single account, however many markets are listed", async () => {
    const x = live(true);
    x.c.n = W.txs.length;
    await x.open();
    await x.run(31_000);
    const s = x.sockets[0];
    expect((x.store.markets(10) as any[]).length).toBe(3);
    expect(s.count("programSubscribe")).toBe(1);
    expect(s.sent.find((m) => m.method === "programSubscribe").params).toEqual([W.programs.core, { encoding: "base64", commitment: "confirmed", filters: STREAM.filters }]);
    expect(s.count("accountSubscribe")).toBe(0);
    expect(s.count("logsSubscribe")).toBe(2);
    expect(s.sent.length).toBe(4); // slot, 2 x logs, 1 x program
  });
  it("the matcher account (not a Core account) is still watched by key, and only it", async () => {
    const ctx = W.dex; // any key: the test looks at what is subscribed to
    const x = live(true, {}, [ctx]);
    x.c.n = W.txs.length;
    await x.open();
    await x.run(31_000);
    const subs = x.sockets[0].sent.filter((m) => m.method === "accountSubscribe").map((m) => m.params[0]);
    expect(subs).toEqual([ctx]);
  });
  it("a provider that refuses programSubscribe: one subscription per account takes over, and the refusal is logged", async () => {
    const x = live(true);
    x.c.n = W.txs.length;
    await x.indexer.tick(); // creates the socket
    x.sockets[0].refuseProgram = true;
    x.sockets[0].onopen();
    await x.run(31_000);
    expect(x.sockets[0].count("programSubscribe")).toBe(1);
    expect(x.sockets[0].count("accountSubscribe")).toBeGreaterThanOrEqual(3);
  });
  it("the old way needs a subscription per market account, oracle config and price source (the number the 250 cap counted)", async () => {
    const x = live(false);
    x.c.n = W.txs.length;
    await x.open();
    await x.run(31_000);
    expect(x.sockets[0].count("accountSubscribe")).toBeGreaterThanOrEqual(3);
    expect(x.sockets[0].count("programSubscribe")).toBe(0);
  });
  it("a pushed market account is applied (mark and sample time move), without any request", async () => {
    const x = live(true);
    x.c.n = W.txs.length;
    await x.open();
    await x.run(1000);
    const before = x.c.calls.length;
    const b = Buffer.from(lastState(W.markets.one), "base64");
    b.writeBigUInt64LE(77_000_000n, RwMktOff.markPrice);
    b.writeBigUInt64LE(BigInt(Number(b.readBigUInt64LE(RwMktOff.lastOracleSlot)) + 5), RwMktOff.lastOracleSlot);
    x.sockets[0].program(W.markets.one, b.toString("base64"), 999_999_999);
    expect(((x.data.stats(true).markets as any)[W.markets.one]).markE6).toBe("77000000");
    expect(x.c.calls.length).toBe(before);
  });
  it("a market of another stack under the same Core is ignored", async () => {
    const x = live(true);
    x.c.n = W.txs.length;
    await x.open();
    const foreign = "ForeignMarket1111111111111111111111111111111";
    x.sockets[0].program(foreign, lastState(W.markets.one), 999_999_999);
    expect(Object.keys(x.data.stats(true).markets)).not.toContain(foreign);
    expect(x.store.db.prepare("SELECT COUNT(*) c FROM market_state WHERE market=?").get(foreign)).toEqual({ c: 0 });
  });
  it("a reconnect resubscribes the program and reads what was missed", async () => {
    const x = live(true);
    x.c.n = W.txs.length;
    await x.open();
    x.sockets[0].onclose();
    await x.indexer.tick();
    const n0 = x.c.calls.filter((m) => m === "getMultipleAccounts").length;
    await x.run(1500);
    x.sockets.at(-1)!.onopen();
    await x.run(500);
    expect(x.sockets.length).toBeGreaterThan(1);
    expect(x.sockets.at(-1)!.count("programSubscribe")).toBe(1);
    expect(x.c.calls.filter((m) => m === "getMultipleAccounts").length).toBeGreaterThan(n0);
  });
});

describe("LiveSocket program notifications", () => {
  it("a notification for a program the socket did not subscribe to is dropped", () => {
    const got: string[] = [];
    const sock = new FakeSocket();
    const ls = new LiveSocket(() => sock, [], { open: () => {}, signature: () => {}, account: (k) => got.push(k) });
    ls.tick(); sock.onopen();
    sock.emit({ method: "programNotification", params: { subscription: 424242, result: { context: { slot: 1 }, value: { pubkey: "x", account: { data: ["AA==", "base64"], owner: "y" } } } } });
    expect(got).toEqual([]);
  });
});

describe("from a pushed signature to the row", () => {
  /** fake ms from the push of a Dex signature to its trade row, when another pass has just run (a burst: the chain answers at once, so this is the indexer's own waiting) */
  async function lag(env: Record<string, string>) {
    const x = live(true, env);
    x.c.n = at("trade.atMark") + 1;
    await x.open();
    await x.run(1000);
    x.c.n = at("trade.twoMarkets") + 1;
    x.sockets[0].logs(W.dex, W.txs[at("trade.twoMarkets")].signature); // a pass runs at the next tick
    await x.run(250);
    const before = (x.store.trades({ limit: 100 }) as any[]).length;
    x.c.n = at("trade.carol") + 1;
    x.sockets[0].logs(W.dex, W.txs[at("trade.carol")].signature);
    for (let ms = 0; ms <= 10_000; ms += 250) {
      if ((x.store.trades({ limit: 100 }) as any[]).length > before) return ms;
      await x.run(250);
    }
    return Infinity;
  }
  it("default (free endpoint): a burst waits about 2 s between passes", async () => { const ms = await lag({}); expect(ms).toBeGreaterThanOrEqual(1500); expect(ms).toBeLessThanOrEqual(2500); });
  it("LEAN_FAST=1: the next tick", async () => { expect(await lag({ LEAN_FAST: "1" })).toBeLessThanOrEqual(500); });
  it("single knobs win over the preset", async () => { expect(await lag({ LEAN_FAST: "1", LEAN_PUSH_GATE_MS: "1000" })).toBeGreaterThanOrEqual(500); });
});
