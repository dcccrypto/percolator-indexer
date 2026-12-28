/**
 * rewrite-v1, the live side: the recorded scenario of the real Core (tests/lean/fixtures/rewrite-world.json) replayed through the service's loop
 * as a chain that grows one transaction at a time, the websocket with its failures, and the RPC budget.
 */
import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer, websocketUrl, type SocketLike } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";

process.env.NETWORK ??= "devnet";
const W = JSON.parse(readFileSync(new URL("./fixtures/rewrite-world.json", import.meta.url), "utf8"));
process.env.PROGRAM_ID ??= W.programs.core;
const programs = programsFromJson({ core: W.programs.core, propAmm: W.programs.propAmm, insurance: W.programs.insurance, dex: W.dex, coreRules: "rewrite-v1" });
const at = (label: string) => W.txs.findIndex((t: any) => t.label === label) as number;

/** the chain as it stood after the first `n` transactions of the scenario */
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
        for (let i = seen.length - 1; i >= 0; i--) {
          const s = seen[i].states[k];
          if (s) return s.post ? { data: [s.post, "base64"], owner: Buffer.from(s.post, "base64").length === 272 ? W.programs.propAmm : W.programs.core } : null;
        }
        return null;
      });
      return { context: { slot: seen.at(-1)?.response.slot ?? 0 }, value };
    }
    throw new Error(`unexpected ${method}`);
  };
  return { c, rpc, time: () => W.txs[Math.max(0, c.n - 1)].response.blockTime * 1000 + 500 };
}

describe("the recorded scenario, followed live", () => {
  it("records each fill once, resolves takeover and liquidation, and serves stats, candles and new markets", async () => {
    const { c, rpc, time } = chain();
    const store = new LocalLeanStore(":memory:");
    const data = new MarketData(store.db, {}, [], time);
    const indexer = new Indexer({ store, rpc, programs, sources: [W.dex, W.programs.insurance], pollMs: 30_000, market: { data, dex: W.dex }, now: time });
    for (c.n = 1; c.n <= W.txs.length; c.n++) {
      expect(await indexer.pass()).not.toBeNull();
      await indexer.sample();
    }
    c.n = W.txs.length;
    expect(indexer.lastErr).toBe("");

    const trades = store.trades({ limit: 100 }) as any[];
    expect(new Set(trades.map((t) => `${t.tx_signature}/${t.leg_index}/${t.slab_address}`)).size).toBe(trades.length);
    const liquidations = store.events({ kind: "liquidation", limit: 10 }) as any[];
    // Core logs nothing about either: no size. The loser of the takeover has a fill that cannot be read (Op 11 "at the mark"), so its side does not follow from the record
    expect(liquidations.map((e) => [e.detail.mode, e.amount, e.detail.victim_side]).sort()).toEqual([["broke", null, null], ["takeover", null, null]]);
    // 10 fills can be read; the one Op 11 "at the mark" cannot without the state before it
    expect(trades.length).toBe(10);
    expect((store.events({ kind: "unresolved_fill", limit: 10 }) as any[]).map((e) => [e.detail.op, e.detail.unknown])).toEqual(expect.arrayContaining([["Trade", undefined], ["Liquidate", ["size", "side"]], ["Liquidate", ["size", "side"]]]));

    const { markets } = data.stats(indexer.complete());
    const three = (store.events({ kind: "market_created", limit: 10 }) as any[]).map((e) => e.slab_address).find((m) => m !== W.markets.one && m !== W.markets.two);
    const s = markets as any;
    expect(s[W.markets.one]).toMatchObject({ markE6: "17482470", high24hE6: "100000000", low24hE6: "17482470", open24hE6: "100000000", volume24hE6: null, trades24h: null, indexE6: null, status: "live" });
    expect(s[W.markets.two]).toMatchObject({ status: "ended", oiLongE6: "0", markE6: "108000000" });
    // market three: one trade of 5 units at 100, funding 400,000 index units at each of 10 cranks: 10 * 400000 * 100 / 100e6 = 4 millionths
    expect(s[three]).toMatchObject({ volume24hE6: "500000000", trades24h: 1, oiLongE6: "500000000", oiShortE6: "500000000", fundingPaidLast8hE6: "4", status: "live" });
    expect(Number(s[three].funding8hE6)).toBeGreaterThan(2000);
    expect(s[three].createdAt).toBe(W.txs[at("createMarket.three")].response.blockTime * 1000);
    expect(s[W.markets.one].funding8hE6).toBe("0");

    const candles = data.candles(three, 60, undefined, true);
    expect(candles.length).toBeGreaterThan(0);
    expect(candles.reduce((a, k) => a + BigInt(k.v!), 0n)).toBe(500_000_000n);
    expect(data.candles(three, 86400, undefined, true)).toHaveLength(1);
    expect(data.candles(three, 60, candles[0].t, true)).toEqual([]);

    const all = store.markets(10) as any[];
    expect(all).toHaveLength(3);
    expect(store.markets(10, Math.max(...all.map((m) => m.indexedAt)))).toEqual([]);
    expect(store.markets(10, 0)).toHaveLength(3);
  });
});

class FakeSocket implements SocketLike {
  onopen: any = null; onclose: any = null; onerror: any = null; onmessage: any = null;
  sent: any[] = [];
  closed = false;
  send(d: string) { const m = JSON.parse(d); this.sent.push(m); if (m.method !== "slotSubscribe") this.emit({ id: m.id, result: 1000 + m.id }); }
  close() { this.closed = true; }
  emit(m: unknown) { this.onmessage?.({ data: JSON.stringify(m) }); }
  beat() { this.emit({ method: "slotNotification", params: { subscription: 1, result: { slot: 1 } } }); }
  logs(address: string, signature: string) {
    const s = this.sent.find((m) => m.method === "logsSubscribe" && m.params[0].mentions[0] === address);
    this.emit({ method: "logsNotification", params: { subscription: 1000 + s.id, result: { value: { signature, err: null } } } });
  }
}

/** a loop with a fake socket and clock; `launcher` is any address the market creations name (the mint) */
function live() {
  const { c, rpc } = chain();
  const clock = { t: 1_000_000_000_000 };
  const sockets: FakeSocket[] = [];
  const store = new LocalLeanStore(":memory:");
  const data = new MarketData(store.db, {}, [], () => clock.t);
  const indexer = new Indexer({ store, rpc, programs, sources: [W.dex, W.mint], pollMs: 30_000, now: () => clock.t, market: { data, dex: W.dex, launcher: W.mint, socket: () => { const s = new FakeSocket(); sockets.push(s); return s; } } });
  /** `ms` of time, ticking as the service does; the socket (if it lives) keeps beating */
  const run = async (ms: number, beating = true) => {
    for (let t = 0; t < ms; t += 250) { clock.t += 250; if (beating && !sockets.at(-1)?.closed) sockets.at(-1)?.beat(); await indexer.tick(); }
  };
  const listed = () => (store.markets(10) as any[]).map((m) => m.slab_address);
  const open = async () => { await indexer.tick(); sockets.at(-1)!.onopen(); await run(2500); }; // past the second full pass of a fresh database
  return { c, clock, sockets, store, indexer, run, listed, open };
}

describe("websocket, dropped and missed", () => {
  it("a pushed signature puts a new market in the list within seconds", async () => {
    const x = live();
    x.c.n = at("createMarket.one") + 1;
    await x.open();
    expect(x.listed()).toEqual([W.markets.one]);
    expect(x.sockets[0].sent.filter((m) => m.method === "logsSubscribe").map((m) => m.params[0].mentions[0])).toEqual([W.dex, W.mint]);
    x.c.n = at("createMarket.two") + 1;
    x.sockets[0].logs(W.mint, W.txs[at("createMarket.two")].signature);
    await x.run(1500);
    expect(x.listed()).toContain(W.markets.two);
    expect(x.sockets[0].sent.some((m) => m.method === "accountSubscribe" && m.params[0] === W.markets.two)).toBe(true);
  });

  it("socket down: the Launcher poll finds the market in 2 s without marking it seen; the reconnect reads what was missed, once", async () => {
    const x = live();
    x.c.n = at("createMarket.one") + 1;
    await x.open();
    x.sockets[0].onclose();
    x.c.n = at("createMarket.two") + 1;
    await x.indexer.tick();
    await x.run(2500, false);
    expect(x.listed()).toContain(W.markets.two);
    const created = W.txs[at("createMarket.two")].signature;
    expect(x.store.seen(created)).toBe(false);
    x.c.n = at("trade.carol") + 1; // happens while nobody pushes
    x.sockets.at(-1)!.onopen();
    await x.run(500);
    expect(x.store.seen(created)).toBe(true);
    expect((x.store.trades({ limit: 100 }) as any[]).length).toBe(3);
  });

  it("a signature the socket never pushed is read by the next safety pass", async () => {
    const x = live();
    x.c.n = at("trade.twoMarkets") + 1;
    await x.open();
    const before = (x.store.trades({ limit: 100 }) as any[]).length;
    x.c.n = at("trade.carol") + 1;
    await x.run(30_000);
    expect((x.store.trades({ limit: 100 }) as any[]).length).toBe(before);
    await x.run(31_000);
    expect((x.store.trades({ limit: 100 }) as any[]).length).toBe(before + 1);
  });

  it("a silent socket is dropped and replaced", async () => {
    const x = live();
    x.c.n = 3;
    await x.open();
    await x.run(12_000, false);
    expect(x.sockets[0].closed).toBe(true);
    expect(x.sockets.length).toBeGreaterThan(1);
  });

  it("websocket url", () => {
    expect(websocketUrl("http://127.0.0.1:8899", undefined)).toBe("ws://127.0.0.1:8900/");
    expect(websocketUrl("https://api.devnet.solana.com", undefined)).toBe("wss://api.devnet.solana.com/");
    expect(websocketUrl("https://x.example", "off")).toBeNull();
    expect(websocketUrl("https://x.example", "wss://y.example")).toBe("wss://y.example");
  });
});

describe("RPC budget (nothing happening on chain)", () => {
  async function perMinute(markets: number, up: boolean) {
    const clock = { t: 1_000_000_000_000 };
    let calls = 0;
    const rpc: RpcCall = async (method, params) => { calls++; return method === "getMultipleAccounts" ? { context: { slot: 1 }, value: (params[0] as string[]).map(() => null) } : []; };
    const store = new LocalLeanStore(":memory:");
    const manifest = Array.from({ length: markets }, (_, i) => ({ market: `market${i}` }));
    let socket: FakeSocket | undefined;
    // the four sources of a full stack: Dex, Launcher, RiskController, insurance
    const indexer = new Indexer({ store, rpc, programs, sources: ["dex", "launcher", "rc", "insurance"], pollMs: 30_000, now: () => clock.t,
      market: { data: new MarketData(store.db, {}, manifest, () => clock.t), dex: "dex", launcher: "launcher", ...(up ? { socket: () => (socket = new FakeSocket()) } : {}) } });
    const run = async (ms: number) => { for (let t = 0; t < ms; t += 250) { clock.t += 250; socket?.beat(); await indexer.tick(); if (socket && !socket.sent.length) socket.onopen(); } };
    await run(60_000);
    calls = 0;
    await run(600_000);
    return calls / 10;
  }
  it("stays small", async () => {
    const got = { upIdle: await perMinute(0, true), up10: await perMinute(10, true), downIdle: await perMinute(0, false), down10: await perMinute(10, false) };
    console.log("requests per minute", JSON.stringify(got));
    expect(got.upIdle).toBeLessThanOrEqual(5);
    expect(got.up10).toBeLessThanOrEqual(7);
    expect(got.down10).toBeLessThanOrEqual(45);
  });
});
