/** GET /lean/stream: rows arrive once, in order, filtered; a reconnect with Last-Event-ID gets exactly what it missed (also after a restart); too far behind = reset. */
import http from "node:http";
import { afterEach, describe, expect, it } from "vitest";
import { createApi } from "../../src/lean/api.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { RW_MARKET_SIZE, RwMktOff } from "../../src/lean/layout.js";

const indexer = { lastPass: Date.now(), lastSlot: 1, passes: 1, lastErr: "", behind: false, socket: null, complete: () => true, status: () => ({ slot: 1, complete: true }), requestsLastMinute: () => 0, staleMs: 300_000 };
const servers: http.Server[] = [];
afterEach(() => { for (const s of servers.splice(0)) s.close(); });

const trade = (i: number, trader = "T1", market = "M1") => ({ tx_signature: `sig${i}`, leg_index: 0, slab_address: market, trader, side: "long", size: "1", price: 1, fee: 0, is_liquidation: false, created_at: new Date(1_700_000_000_000 + i * 1000).toISOString() }) as never;

async function boot(store: LocalLeanStore, data: MarketData | null = null) {
  const api = createApi({ store, data, indexer, coreRules: "rewrite-v1", corsOrigins: ["*"] });
  const srv = http.createServer(api); servers.push(srv);
  await new Promise<void>((r) => srv.listen(0, "127.0.0.1", () => r()));
  return { api, port: (srv.address() as { port: number }).port, srv };
}
interface Msg { event: string; id?: string; data: any }
/** an SSE client: collects messages until `n` arrived */
function sse(port: number, path: string, lastId?: string) {
  const msgs: Msg[] = []; let buf = ""; let req!: http.ClientRequest; let waiters: (() => void)[] = [];
  const ready = new Promise<void>((resolve) => {
    req = http.get({ port, host: "127.0.0.1", path, headers: lastId ? { "last-event-id": lastId } : {} }, (res) => {
      res.setEncoding("utf8");
      res.on("data", (c: string) => {
        buf += c;
        for (let i = buf.indexOf("\n\n"); i >= 0; i = buf.indexOf("\n\n")) {
          const block = buf.slice(0, i); buf = buf.slice(i + 2);
          const m: Msg = { event: "message", data: null };
          for (const line of block.split("\n")) { if (line.startsWith("event: ")) m.event = line.slice(7); else if (line.startsWith("id: ")) m.id = line.slice(4); else if (line.startsWith("data: ")) m.data = JSON.parse(line.slice(6)); }
          if (m.data !== null) msgs.push(m);
        }
        waiters.forEach((w) => w()); waiters = [];
      });
      resolve();
    });
  });
  const until = async (pred: () => boolean, ms = 3000) => { const end = Date.now() + ms; while (!pred() && Date.now() < end) await new Promise<void>((r) => { waiters.push(r); setTimeout(r, 50); }); return pred(); };
  return { msgs, ready, until, close: () => req.destroy() };
}

describe("SSE stream", () => {
  it("a new trade arrives once, with an id, to a connected reader; filters hold", async () => {
    const store = new LocalLeanStore(":memory:"); const deps = store.deps();
    const { api, port } = await boot(store);
    const all = sse(port, "/lean/stream"), mine = sse(port, "/lean/stream?trader=T2"), mkt = sse(port, "/lean/stream?market=M9");
    await Promise.all([all.ready, mine.ready, mkt.ready]); await all.until(() => all.msgs.length >= 1);
    expect(all.msgs[0].event).toBe("hello");
    await deps.insertTradeRows([trade(1), trade(2, "T2")]); api.hub.pump();
    await all.until(() => all.msgs.filter((m) => m.event === "trade").length >= 2); await mine.until(() => mine.msgs.some((m) => m.event === "trade"));
    expect(all.msgs.filter((m) => m.event === "trade").map((m) => m.data.tx_signature)).toEqual(["sig1", "sig2"]);
    expect(all.msgs.filter((m) => m.event === "trade")[0].data.kind).toBe("trade");
    expect(mine.msgs.filter((m) => m.event === "trade").map((m) => m.data.tx_signature)).toEqual(["sig2"]);
    expect(mkt.msgs.filter((m) => m.event === "trade")).toEqual([]);
    api.hub.pump(); // nothing new: nothing sent again
    await new Promise((r) => setTimeout(r, 100));
    expect(all.msgs.filter((m) => m.event === "trade").length).toBe(2);
    for (const c of [all, mine, mkt]) c.close();
  });

  it("a reconnect with Last-Event-ID gets exactly the rows it missed: no gap, no duplicate", async () => {
    const store = new LocalLeanStore(":memory:"); const deps = store.deps();
    const { api, port } = await boot(store);
    const a = sse(port, "/lean/stream"); await a.ready;
    await deps.insertTradeRows([trade(1), trade(2)]); api.hub.pump();
    await a.until(() => a.msgs.filter((m) => m.event === "trade").length >= 2);
    const lastId = a.msgs.filter((m) => m.event === "trade").at(-1)!.id!;
    a.close();
    await deps.insertTradeRows([trade(3), trade(4), trade(5)]); api.hub.pump(); // while nobody listened
    const b = sse(port, "/lean/stream", lastId); await b.ready;
    await b.until(() => b.msgs.some((m) => m.event === "hello"));
    expect(b.msgs.filter((m) => m.event === "trade").map((m) => m.data.tx_signature)).toEqual(["sig3", "sig4", "sig5"]);
    await deps.insertTradeRows([trade(6)]); api.hub.pump();
    await b.until(() => b.msgs.filter((m) => m.event === "trade").length >= 4);
    expect(b.msgs.filter((m) => m.event === "trade").map((m) => m.data.tx_signature)).toEqual(["sig3", "sig4", "sig5", "sig6"]);
    b.close();
  });

  it("the same after the indexer restarted (a new hub on the same database)", async () => {
    const store = new LocalLeanStore(":memory:"); const deps = store.deps();
    const one = await boot(store);
    const a = sse(one.port, "/lean/stream"); await a.ready;
    await deps.insertTradeRows([trade(1)]); one.api.hub.pump();
    await a.until(() => a.msgs.some((m) => m.event === "trade"));
    const lastId = a.msgs.find((m) => m.event === "trade")!.id!;
    a.close(); one.api.hub.stop(); one.srv.close();
    await deps.insertTradeRows([trade(2), trade(3)]);
    const two = await boot(store); // new process: its marks start at the end of the database
    const b = sse(two.port, "/lean/stream", lastId); await b.ready;
    await b.until(() => b.msgs.some((m) => m.event === "hello"));
    expect(b.msgs.filter((m) => m.event === "trade").map((m) => m.data.tx_signature)).toEqual(["sig2", "sig3"]);
    b.close();
  });

  it("too far behind, or an id from another database: reset, then hello with the current id", async () => {
    const store = new LocalLeanStore(":memory:"); const deps = store.deps();
    await deps.insertTradeRows(Array.from({ length: 1005 }, (_, i) => trade(i)));
    const { port } = await boot(store);
    const far = sse(port, "/lean/stream", "0.0"); await far.ready; await far.until(() => far.msgs.some((m) => m.event === "hello"));
    expect(far.msgs.filter((m) => m.event !== "beat").map((m) => m.event)).toEqual(["reset", "hello"]);
    const ahead = sse(port, "/lean/stream", "999999.0"); await ahead.ready; await ahead.until(() => ahead.msgs.some((m) => m.event === "hello"));
    expect(ahead.msgs.filter((m) => m.event !== "beat").map((m) => m.event)).toEqual(["reset", "hello"]);
    expect(ahead.msgs[1].id).toBe(far.msgs[1].id);
    far.close(); ahead.close();
  });

  it("changed marks are pushed once, with their age", async () => {
    const store = new LocalLeanStore(":memory:");
    let t = 1_700_000_000_000;
    const data = new MarketData(store.db, {}, [{ market: "MK" }], () => t);
    const { api, port } = await boot(store, data);
    const a = sse(port, "/lean/stream"); await a.ready; await a.until(() => a.msgs.length >= 1);
    const b = new Uint8Array(RW_MARKET_SIZE); b.set([77, 75, 84, 80], 0); new DataView(b.buffer).setBigUint64(RwMktOff.markPrice, 5_000_000n, true); new DataView(b.buffer).setBigUint64(RwMktOff.lastOracleSlot, 100n, true);
    data.apply("MK", { data: b, owner: "x" }, 101);
    api.hub.marks(); api.hub.marks(); // the second call has nothing new
    await a.until(() => a.msgs.filter((m) => m.event === "marks").length >= 2);
    const marks = a.msgs.filter((m) => m.event === "marks");
    expect(marks.length).toBe(2); // the one on joining (no mark yet), then the change, once
    expect(marks[0].data.m[0][1]).toBeNull();
    expect(marks[1].data.m[0].slice(0, 2)).toEqual(["MK", "5000000"]);
    expect(typeof marks[1].data.m[0][2]).toBe("number");
    a.close();
  });

  it("a client that joins late gets every current mark at once, not only the next change", async () => {
    const store = new LocalLeanStore(":memory:");
    const data = new MarketData(store.db, {}, [{ market: "MK" }], () => 1_700_000_000_000);
    const { api, port } = await boot(store, data);
    const b = new Uint8Array(RW_MARKET_SIZE); b.set([77, 75, 84, 80], 0); new DataView(b.buffer).setBigUint64(RwMktOff.markPrice, 6_000_000n, true); new DataView(b.buffer).setBigUint64(RwMktOff.lastOracleSlot, 100n, true);
    data.apply("MK", { data: b, owner: "x" }, 101);
    api.hub.marks(); // nobody connected: nothing sent
    const late = sse(port, "/lean/stream"); await late.ready;
    await late.until(() => late.msgs.some((m) => m.event === "marks"));
    expect(late.msgs.find((m) => m.event === "marks")!.data.m[0].slice(0, 2)).toEqual(["MK", "6000000"]);
    late.close();
  });

  it("a list carries the stream id it was built at: resuming from it misses no row, even when the list was cached", async () => {
    const store = new LocalLeanStore(":memory:"); const deps = store.deps();
    const { api, port } = await boot(store);
    await deps.insertTradeRows([trade(1)]); api.hub.pump();
    const get = (path: string) => new Promise<{ id: string; body: any }>((resolve) => http.get({ port, host: "127.0.0.1", path }, (res) => { let s = ""; res.on("data", (c) => (s += c)); res.on("end", () => resolve({ id: String(res.headers["x-stream-id"]), body: JSON.parse(s) })); }));
    const list = await get("/lean/trades"); // cached now, with row 1 only
    await deps.insertTradeRows([trade(2)]); api.hub.pump();
    const again = await get("/lean/trades"); // inside the cache floor: still the old list
    expect(again.body.trades.map((t: any) => t.tx_signature)).toEqual(["sig1"]);
    expect(again.id).toBe(list.id);
    const c = sse(port, "/lean/stream?lastEventId=" + again.id); await c.ready;
    await c.until(() => c.msgs.some((m) => m.event === "hello"));
    expect(c.msgs.filter((m) => m.event === "trade").map((m) => m.data.tx_signature)).toEqual(["sig2"]);
    c.close();
  });

  it("the response cache is bounded in bytes however many different limits are asked", async () => {
    const store = new LocalLeanStore(":memory:"); const deps = store.deps();
    await deps.insertTradeRows(Array.from({ length: 300 }, (_, i) => trade(i, "T" + (i % 3))));
    const api = createApi({ store, data: null, indexer, coreRules: "rewrite-v1", corsOrigins: ["*"], maxBytes: 200_000 });
    const srv = http.createServer(api); servers.push(srv); await new Promise<void>((r) => srv.listen(0, "127.0.0.1", () => r()));
    const port = (srv.address() as { port: number }).port;
    for (let n = 1; n <= 300; n++) await new Promise<void>((resolve) => http.get({ port, host: "127.0.0.1", path: `/lean/trades?limit=${n}` }, (res) => { res.resume(); res.on("end", () => resolve()); }));
    expect(api.cacheBytes()).toBeLessThanOrEqual(200_000);
    expect(api.cacheSize()).toBeGreaterThanOrEqual(1); expect(api.cacheSize()).toBeLessThan(300); // it did evict
  });

  it("a reader that stops reading is dropped once about 1 MB is queued for it", () => {
    const store = new LocalLeanStore(":memory:"); const deps = store.deps();
    const api = createApi({ store, data: null, indexer, coreRules: "rewrite-v1", corsOrigins: ["*"] });
    let destroyed = false;
    const res = { writableLength: 0, writeHead() { /* */ }, write() { return true; }, end() { /* */ }, destroy() { destroyed = true; } } as unknown as http.ServerResponse;
    const req = { headers: {}, socket: { setTimeout() { /* */ }, setNoDelay() { /* */ } }, on() { /* */ } } as unknown as http.IncomingMessage;
    api.hub.attach(req, res, new URLSearchParams());
    expect(api.hub.size).toBe(1);
    (res as any).writableLength = 1_500_000;
    void deps.insertTradeRows([trade(1)]); api.hub.pump();
    expect(api.hub.size).toBe(0); expect(destroyed).toBe(true);
  });
});

describe("SSE stream: beat and multi-value filters", () => {
  it("a joining client gets a beat at once and every beat has the server's view; comma lists filter several traders and cap at 8", async () => {
    const store = new LocalLeanStore(":memory:"); const deps = store.deps();
    const { api, port } = await boot(store);
    const two = sse(port, "/lean/stream?trader=T2,T3"), none = sse(port, "/lean/stream?trader=" + Array.from({ length: 9 }, (_, i) => `X${i}`).join(","));
    await Promise.all([two.ready, none.ready]); await two.until(() => two.msgs.some((m) => m.event === "beat"));
    const b = two.msgs.find((m) => m.event === "beat")!;
    expect(typeof b.data.asOf).toBe("number"); expect(b.data.slot).toBe(1); expect(b.data.ws).toBe("off"); expect(b.data.passAgeMs).toBeGreaterThanOrEqual(0); expect(b.id).toBeUndefined();
    api.hub.beat(); await two.until(() => two.msgs.filter((m) => m.event === "beat").length >= 2);
    await deps.insertTradeRows([trade(1, "T1"), trade(2, "T2"), trade(3, "T3"), trade(4, "X8")]); api.hub.pump();
    await two.until(() => two.msgs.filter((m) => m.event === "trade").length >= 2); await none.until(() => none.msgs.some((m) => m.event === "hello"));
    expect(two.msgs.filter((m) => m.event === "trade").map((m) => m.data.tx_signature)).toEqual(["sig2", "sig3"]);
    // only the first 8 of 9 values count: X8 is the 9th, so that reader hears nothing for it
    await new Promise((r) => setTimeout(r, 150));
    expect(none.msgs.filter((m) => m.event === "trade")).toEqual([]);
    two.close(); none.close();
  });
});
