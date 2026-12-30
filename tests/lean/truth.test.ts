/** Five places where the history or the market data said something else than the chain (found on b99be257). Recorded transactions where there are some. */
import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { Indexer } from "../../src/lean/live.js";
import { readyOf } from "../../src/lean/health.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData, sourcePrice } from "../../src/lean/marketData.js";

process.env.NETWORK ??= "devnet";
const fixture = (n: string) => JSON.parse(readFileSync(new URL(`./fixtures/${n}.json`, import.meta.url), "utf8"));
const W = fixture("rewrite-world"), L = fixture("rewrite-launch");
process.env.PROGRAM_ID ??= W.programs.core;

interface Tx { signature: string; response: any; err?: unknown; states?: any }
const keys = (t: Tx): string[] => t.response.transaction.message.accountKeys.map((k: any) => k.pubkey ?? k);
/** a node that knows `txs()`, oldest first */
const node = (txs: () => Tx[], accounts: (k: string) => unknown = () => null) => {
  const count = { list: 0 };
  const rpc: RpcCall = async (method, params) => {
    const all = txs();
    if (method === "getSignaturesForAddress") {
      count.list++;
      const [address, o] = params as [string, { limit: number; before?: string }];
      let l = all.filter((t) => keys(t).includes(address)).reverse();
      if (o.before) l = l.slice(l.findIndex((t) => t.signature === o.before) + 1);
      return l.slice(0, o.limit).map((t) => ({ signature: t.signature, slot: t.response.slot, err: t.err ?? null }));
    }
    if (method === "getTransaction") return all.find((t) => t.signature === params[0])?.response ?? null;
    if (method === "getMultipleAccounts") return { context: { slot: all.at(-1)?.response.slot ?? 0 }, value: (params[0] as string[]).map(accounts) };
    if (method === "getRecentPerformanceSamples") return [];
    throw new Error(`unexpected ${method}`);
  };
  return { rpc, count };
};

describe("a fill whose matcher changed its settings afterwards", () => {
  const at = (label: string) => W.txs.findIndex((t: any) => t.label === label) as number;
  const fill = W.txs[at("matcher.bothSides")], update = at("amm.update");
  const ctx = Object.keys(W.txs[update].states).find((k) => Buffer.from(W.txs[update].states[k]?.post ?? "", "base64").length === 272)!;
  const programs = programsFromJson({ core: W.programs.core, propAmm: W.programs.propAmm, insurance: W.programs.insurance, dex: W.dex, coreRules: "rewrite-v1" });
  /** the fill and the change land before the pass; `looks` = after how many transactions the account is read */
  const run = async (looks: number[]) => {
    let n = at("matcher.bothSides");
    const seen = () => W.txs.slice(0, n) as Tx[], time = () => W.txs[n - 1].response.blockTime * 1000 + 500;
    const { rpc } = node(seen, (k) => {
      const s = seen().reverse().find((t) => t.states[k])?.states[k];
      return s?.post ? { data: [s.post, "base64"], owner: Buffer.from(s.post, "base64").length === 272 ? W.programs.propAmm : W.programs.core } : null;
    });
    const store = new LocalLeanStore(":memory:"), data = new MarketData(store.db, {}, [], time, [ctx]);
    const indexer = new Indexer({ store, rpc, programs, sources: [W.dex, W.programs.insurance], pollMs: 30_000, market: { data, dex: W.dex }, now: time });
    await indexer.pass(); await indexer.pass();
    for (const k of looks) { n = k; await indexer.sample(); }
    n = update + 1;
    await indexer.pass();
    const rows = (store.trades({ limit: 100 }) as any[]).filter((t) => t.tx_signature === fill.signature).sort((a, b) => a.leg_index - b.leg_index).map((t) => [t.price, t.size]);
    return { rows, told: (store.events({ kind: "unresolved_fill", limit: 50 }) as any[]).filter((e) => e.signature === fill.signature).length };
  };
  const TRUE = [[99.65, "1000000"], [100.84, "4000000"]];

  it("only the changed account was seen: no price is made up, the fill is told as unread", async () => {
    expect(await run([update + 1])).toEqual({ rows: [], told: 1 });
  });
  it("the account was seen before the change, too: the fill has the price it got", async () => {
    expect(await run([update, update + 1])).toEqual({ rows: TRUE, told: 0 });
  });
});

const launchPrograms = programsFromJson({ core: L.programs.core, launcher: L.programs.launcher, insurance: L.programs.insurance, dex: L.dex, coreRules: "rewrite-v1" });
const cfg = L.launch.response.transaction.message.instructions[2].accounts[0], POOL = "BufPool111111111111111111111111111111111111", REG = "Reg1111111111111111111111111111111111111111";
/** Launcher Op 3 on the recorded market: names the Launcher, not the Dex */
const activate = (slot: number, signature = "activate"): Tx => {
  const accounts = [cfg, L.record, L.market, L.adapterCfg, POOL, REG, L.feed], p = L.programs.launcher;
  return { signature, response: { slot, blockTime: L.launch.response.blockTime + 5,
    transaction: { signatures: [signature], message: { accountKeys: [...accounts, p].map((pubkey) => ({ pubkey })), instructions: [{ programId: p, accounts, data: "21So" /* [3, 0, 0] */, stackHeight: 1 }] } },
    meta: { err: null, innerInstructions: [], logMessages: [`Program ${p} invoke [1]`, "Program log: 0x5d, 0x1, 0x0, 0x0, 0x0", `Program ${p} success`], preTokenBalances: [], postTokenBalances: [] } } };
};
const nothing = (signature: string, slot: number, addrs: string[]): Tx => ({ signature, response: { slot, blockTime: L.launch.response.blockTime + 5, transaction: { signatures: [signature], message: { accountKeys: addrs.map((pubkey) => ({ pubkey })), instructions: [] } }, meta: { err: null, innerInstructions: [], logMessages: [], preTokenBalances: [], postTokenBalances: [] } } });
const launched = (txs: Tx[], store = new LocalLeanStore(":memory:")) => {
  const { rpc, count } = node(() => txs), now = () => 1_800_000_000_000;
  const start = () => new Indexer({ store, rpc, programs: launchPrograms, sources: [L.dex, L.programs.launcher, L.programs.insurance], pollMs: 30_000, market: { data: new MarketData(store.db, {}, [], now), dex: L.dex, launcher: L.programs.launcher }, now });
  return { store, count, start, status: () => (store.markets(10) as any[])[0]?.status };
};

describe("several transactions in one slot, listed by several sources", () => {
  const slot = L.launch.response.slot;
  it("a market launched and activated in one slot is active", async () => {
    const x = launched([L.launch, activate(slot)]), i = x.start();
    const r = await i.pass();
    expect(r!.signatures).toEqual([L.launch.signature, "activate"]);
    expect(r!.ownerUnknown).toEqual([]);
    expect(x.status()).toBe("active");
  });
  it("whatever stands around them, each source's own order is kept", async () => {
    const D = L.dex, P = L.programs.launcher, I = L.programs.insurance;
    const txs = [nothing("p1", slot, [P]), nothing("dp", slot, [D, P]), nothing("i1", slot, [I]), nothing("d1", slot, [D]), nothing("di", slot, [D, I]), nothing("p2", slot, [P]), nothing("dpi", slot, [D, P, I]), nothing("i2", slot, [I]), nothing("p3", slot + 1, [P])];
    const got = (await launched(txs).start().pass())!.signatures;
    expect([...got].sort()).toEqual(txs.map((t) => t.signature).sort());
    for (const s of [D, P, I]) { const own = txs.filter((t) => keys(t).includes(s)).map((t) => t.signature); expect(got.filter((g) => own.includes(g))).toEqual(own); }
  });
});

describe("a push read for the Dex alone", () => {
  const D = L.dex, P = L.programs.launcher, slot = L.launch.response.slot + 4;
  /** an activation nobody pushed, under 100 others of the Launcher and one that names the Dex, too */
  const burst = (from = slot, tag = "") => [activate(from, `activate${tag}`), ...Array.from({ length: 100 }, (_, i) => nothing(`noise${tag}${i}`, from + 1 + i, [P])), nothing(`shared${tag}`, from + 101, [D, P])];

  it("does not hide what the other sources have not been read for", async () => {
    const txs: Tx[] = [L.launch], x = launched(txs), i = x.start();
    await i.pass(); await i.pass();
    txs.push(...burst());
    await i.pass([D]);
    expect(x.store.seen("shared")).toBe(true);
    await i.pass();
    expect(x.store.seen("activate")).toBe(true);
    expect(x.status()).toBe("active");
  });
  it("nor over a restart", async () => {
    const txs: Tx[] = [L.launch], x = launched(txs), i = x.start();
    await i.pass(); await i.pass();
    txs.push(...burst());
    await i.pass([D]);
    await x.start().pass();
    expect(x.status()).toBe("active");
  });
  it("a file of an older version is listed whole once, which finds what is missing in it; after that one page is enough", async () => {
    const txs: Tx[] = [L.launch], x = launched(txs), i = x.start();
    await i.pass(); await i.pass();
    txs.push(...burst());
    for (const t of txs) if (t.signature !== "activate") x.store.markSeen(t.signature, t.response.slot); // what b99be257 left
    x.store.db.exec("DELETE FROM meta WHERE k LIKE 'listed:%'");
    const j = x.start();
    expect(j.behind).toBe(true);
    await j.pass();
    expect([j.behind, x.status()]).toEqual([false, "active"]);
    const before = x.count.list;
    await j.pass();
    expect(x.count.list - before).toBe(3);
    expect(x.start().behind).toBe(false);
  });
  it("a source with more than 300,000 signatures: a catch-up over it still ends", async () => {
    const store = new LocalLeanStore(":memory:"), page = Array.from({ length: 1000 }, () => 0);
    store.setMeta("backfilled", "x"); store.setMeta("catchup", "x");
    store.seen = () => true;
    const rpc: RpcCall = async (_m, [address, o]: any) => {
      const from = address !== P ? 301_500 : o.before ? Number(o.before.slice(1)) + 1 : 0;
      return page.slice(0, Math.max(0, 301_500 - from)).map((_, i) => ({ signature: `s${from + i}`, slot: 1_000_000 - from - i, err: null }));
    };
    const i = new Indexer({ store, rpc, programs: launchPrograms, sources: [D, P], pollMs: 30_000 });
    await i.pass();
    expect(i.behind).toBe(false);
  }, 30_000);
  it("a transaction that cannot be fetched keeps the place: nothing under it is hidden", async () => {
    const txs: Tx[] = [L.launch], x = launched(txs), i = x.start();
    await i.pass(); await i.pass();
    const b = burst(), lost = b[0], { rpc } = node(() => txs);
    let fail = true;
    const k = new Indexer({ store: x.store, rpc: async (m, p) => (m === "getTransaction" && p[0] === lost.signature && fail ? null : rpc(m, p)), programs: launchPrograms, sources: [D, P, L.programs.insurance], pollMs: 30_000, now: () => 1_800_000_000_000 });
    await k.pass(); // its first second look, which would find it anyway
    txs.push(...b);
    await k.pass(); await k.pass([D]); await k.pass();
    expect(x.status()).toBe("unverified");
    fail = false;
    await k.pass();
    expect(x.status()).toBe("active");
  });
});

describe("two nodes behind one address, a long listing, a way back", () => {
  const D = L.dex, P = L.programs.launcher, slot = L.launch.response.slot, MIN = 60_000;
  /** `lists` may change what one listing answers; `at` is the clock */
  const setup = async (lists: (address: string, o: { limit: number; before?: string }, all: any[]) => any[] = (_a, _o, all) => all) => {
    const c = { at: 1_800_000_000_000, lists, log: [] as string[], asked: [] as string[] }, txs: Tx[] = [L.launch], store = new LocalLeanStore(":memory:"), { rpc } = node(() => txs);
    const ask: RpcCall = async (m, p: any) => {
      const r: any = await rpc(m, p);
      if (m !== "getSignaturesForAddress") return r;
      c.asked.push(p[0]);
      return c.lists(p[0], p[1], r);
    };
    const start = () => new Indexer({ store, rpc: ask, programs: launchPrograms, sources: [D, P], pollMs: 30_000, now: () => c.at, log: (l) => c.log.push(l) });
    const i = start(); await i.pass(); await i.pass(); await i.pass(); // the third is the first second look
    return { c, txs, store, i, start, status: () => (store.markets(10) as any[])[0]?.status };
  };
  const noise = (n: number, from: number, tag = "n", names = [P]) => Array.from({ length: n }, (_, k) => nothing(`${tag}${k}`, from + k, names));

  it("a node that does not know the last page's signature ends the listing early: the gap stays open and is read from the next one", async () => {
    const x = await setup();
    x.txs.push(activate(slot + 10), ...noise(149, slot + 11));
    x.c.lists = (a, o, all) => (a === P && o.before ? [] : all);
    expect(await x.i.pass()).toBeNull();
    expect(x.i.lastErr).toMatch(/listing/);
    x.c.lists = (_a, _o, all) => all;
    await x.i.pass();
    expect(x.status()).toBe("active");
  });
  it("the same with an empty first page", async () => {
    const x = await setup();
    x.c.lists = () => [];
    expect(await x.i.pass()).toBeNull();
  });
  it("a node that never lists so far back again: given up on after 20 passes and 10 minutes, and said", async () => {
    const x = await setup();
    x.txs.push(...noise(1149, slot + 11)); // more than a page of the second look, too
    x.c.lists = (a, o, all) => (a === P && o.before ? [] : all);
    for (let k = 0; k < 20; k++) { x.c.at += MIN; expect(await x.i.pass()).toBeNull(); }
    x.c.at += MIN;
    expect(await x.i.pass()).not.toBeNull();
    expect(x.c.log.some((l) => l.startsWith("ALARM") && l.includes(P))).toBe(true);
    expect(x.i.complete()).toBe(false);
    x.c.lists = (_a, _o, all) => all;
    x.c.at += MIN;
    expect(await x.i.pass()).not.toBeNull();
  });
  /** 2,500 signatures over the launch, all of the Launcher; page 2 of its listing comes from a node that does not know page 1 */
  const cutAt = (from: number) => (a: string, o: { before?: string }, all: any[]) => (a === P && o.before && (from === 0 || Number(o.before.slice(1)) < from) ? [] : all);
  it("a cut under the place read before, while something older is to be read again: it stays to be read", async () => {
    const x = await setup();
    x.txs.push(activate(slot + 10), ...noise(2500, slot + 11)); x.c.at += 11 * MIN; await x.i.pass(); await x.i.pass();
    expect(x.status()).toBe("active");
    x.store.db.exec("DELETE FROM seen WHERE signature='activate'"); x.store.setMeta("unread", String(slot + 10)); x.store.catchUp();
    x.txs.push(...noise(50, slot + 2600, "z"));
    const j = x.start();
    x.c.lists = cutAt(0);
    expect(await j.pass()).toBeNull();
    expect(j.lastErr).toMatch(/lacks 15\d\d known signature/);
    expect([j.behind, x.store.getMeta("unread"), x.store.seen("activate"), x.store.seen("z0")]).toEqual([true, String(slot + 10), false, false]);
    x.c.lists = (_a, _o, all) => all;
    await j.pass();
    expect([j.behind, x.store.getMeta("unread"), x.store.seen("activate")]).toEqual([false, null, true]);
  });
  /** what b99be257 left: it knows all but the activation, and has no marks */
  const old = async () => {
    const x = await setup();
    x.txs.push(activate(slot + 10), ...noise(2500, slot + 11));
    for (const t of x.txs) if (t.signature !== "activate") x.store.markSeen(t.signature, t.response.slot);
    x.store.db.exec("DELETE FROM meta WHERE k LIKE 'listed:%'");
    return x;
  };
  it("a cut in the first listing of an older version's file: no mark is set, the next pass finds what was missing", async () => {
    const x = await old(), j = x.start();
    x.c.lists = cutAt(0);
    expect(await j.pass()).toBeNull();
    expect([j.behind, x.store.getMeta(`listed:${P}`)]).toEqual([true, null]);
    x.c.lists = (_a, _o, all) => all;
    await j.pass();
    expect([j.behind, x.status()]).toEqual([false, "active"]);
  });
  it("the same when the Dex alone was listed again meanwhile", async () => {
    const x = await old(), j = x.start();
    await j.pass([D]);
    expect([x.store.getMeta(`listed:${D}`), x.store.getMeta(`listed:${P}`)]).toEqual([String(slot), null]);
    x.txs.push(nothing("later", slot + 3000, [D])); await j.pass([D]); // its mark is above all of the Launcher's
    x.c.lists = cutAt(0);
    expect(await j.pass()).toBeNull();
    x.c.lists = (_a, _o, all) => all;
    await j.pass();
    expect([j.behind, x.status()]).toEqual([false, "active"]);
  });
  it("the same for good: taken after 20 passes and 10 minutes, said by /ready, and whole again after a start with a node that has it all", async () => {
    const x = await old(), j = x.start();
    x.c.lists = cutAt(0);
    for (let k = 0; k < 20; k++) { x.c.at += MIN; expect(await j.pass()).toBeNull(); }
    x.c.at += MIN;
    expect(await j.pass()).not.toBeNull();
    const ready = (i: Indexer) => readyOf({ now: x.c.at, startedAt: x.c.at, lastPass: i.lastPass, progressAt: x.c.at, passes: i.passes, behind: i.behind, backfilled: x.store.getMeta("backfilled"), skipped: x.store.skipped() });
    expect([x.store.skipped(), j.complete(), ready(j).ready, ready(j).reasons.join()]).toEqual([1, false, false, expect.stringMatching(/gap/)]);
    x.c.lists = (_a, _o, all) => all;
    const k = x.start();
    expect(k.behind).toBe(true);
    await k.pass();
    expect([x.status(), x.store.skipped(), k.complete(), ready(k).ready]).toEqual(["active", 0, true, true]);
  });
  it("what no source lists is not missed: given up on, or found through its market", async () => {
    const x = await old(), j = x.start();
    x.store.markSeen("gone", 0);
    await j.pass();
    expect([j.behind, x.status()]).toEqual([false, "active"]);
  });
  it("a transaction that a node lists only minutes later is read by the second look", async () => {
    const x = await setup((_a, _o, all) => all.filter((s) => s.signature !== "activate"));
    x.txs.push(activate(slot + 10), nothing("n", slot + 10, [P]));
    await x.i.pass();
    x.txs.push(...noise(1150, slot + 11, "m"));
    await x.i.pass();
    x.c.lists = (_a, _o, all) => all;
    x.txs.push(...noise(5, slot + 1170, "o"));
    await x.i.pass();
    expect(x.status()).toBe("unverified"); // behind the mark
    x.c.at += 11 * MIN;
    await x.i.pass();
    expect(x.status()).toBe("active");
  });
  const long = (n: number, count: { pages: number }, onPage: () => void = () => {}): RpcCall => async (_m, [address, o]: any) => {
    if (address !== P) return [];
    count.pages++; onPage();
    const from = o.before ? Number(o.before.slice(1)) + 1 : 0;
    return Array.from({ length: Math.min(o.limit, Math.max(0, n - from)) }, (_, k) => ({ signature: `s${from + k}`, slot: 1_000_000 - from - k, err: null }));
  };
  it("a catch-up reads back to the mark, not to the first signature", async () => {
    const store = new LocalLeanStore(":memory:"), count = { pages: 0 };
    for (const [k, v] of [["backfilled", "x"], ["winddown_close_v2", "x"], [`listed:${D}`, "0"], [`listed:${P}`, "955000"]]) store.setMeta(k, v);
    store.seen = () => true;
    const i = new Indexer({ store, rpc: long(200_000, count), programs: launchPrograms, sources: [D, P], pollMs: 30_000 });
    await i.pass();
    expect(i.behind).toBe(true); // more than the 40 pages of the first pass after a start
    count.pages = 0;
    await i.pass();
    expect([i.behind, count.pages]).toEqual([false, 46]);
  });
  it("a long listing is progress for /health while it goes on; one that fails at the same place again is not", async () => {
    const store = new LocalLeanStore(":memory:"), count = { pages: 0 }, at: number[] = [];
    store.setMeta("backfilled", "x"); store.seen = () => true;
    let fail = true;
    const i: Indexer = new Indexer({ store, rpc: long(9_500, count, () => { at.push(i.scanned); if (fail && count.pages % 5 === 0) throw new Error("away"); }), programs: launchPrograms, sources: [D, P], pollMs: 30_000 });
    await i.pass();
    expect(new Set(at).size).toBe(5);
    const stuck = i.scanned;
    await i.pass();
    expect(i.scanned).toBe(stuck);
    fail = false;
    await i.pass();
    expect(i.behind).toBe(false);
  });
  it("a file of b99be257 can go back to it: the first start leaves no mark of a catch-up in it", async () => {
    const x = await setup();
    x.store.db.exec("DELETE FROM meta WHERE k LIKE 'listed:%'");
    expect(x.start().behind).toBe(true);
    expect(x.store.getMeta("catchup")).toBeNull();
    expect(x.start().behind).toBe(true); // and a restart begins it again
  });
  it("what is to be read again is reached however old it is", async () => {
    const x = await setup();
    x.txs.push(...noise(2500, slot + 1, "n", [D, P])); await x.i.pass();
    x.store.db.exec("DELETE FROM meta WHERE k='winddown_close_v2'");
    await x.store.deps().insertLeanEvents([{ signature: L.launch.signature, ix_index: 99, inner_index: 0, kind: "dead_leg_cleared", slab_address: L.market, actor: null, subject: null, amount: null, detail: {}, slot, block_time: null } as any]);
    const j = x.start();
    expect([j.behind, x.store.seen(L.launch.signature)]).toEqual([true, false]);
    await j.pass();
    expect([j.behind, x.store.seen(L.launch.signature), x.store.getMeta("unread")]).toEqual([false, true, null]);
  });
  it("a catch-up that an older version left behind is read to the end: that version did not say how far back it must go", async () => {
    const x = await setup();
    x.txs.push(...noise(2500, slot + 1, "n", [D, P])); await x.i.pass();
    x.store.db.prepare("DELETE FROM seen WHERE signature=?").run(L.launch.signature); x.store.setMeta("catchup", "2026-12-31T00:00:00.000Z");
    const j = x.start();
    await j.pass();
    expect([j.behind, x.store.seen(L.launch.signature)]).toEqual([false, true]);
  });
});

describe("funding, when a side was cut between two samples", () => {
  const K = 10_000n, HOUR = 3_600_000, T0 = 1_800_000_000_000, M = "market1";
  const C = 100_000_000n;
  interface Side { oi: bigint; raw: bigint; k: bigint }
  interface S { mark: bigint; long: Side; short: Side }
  const side = (oi: bigint, raw = oi): Side => ({ oi, raw, k: 1_000_000_000_000_000n });
  /** Core Op 4 (Percolator/Core NewPrice `move`): `f` = what longs pay */
  const price = (s: S, mark: bigint, f = 0n): S => {
    const step = (mark - s.mark) * K - f, n = step < 0n ? -step : step;
    const up = (x: Side) => (x.raw === 0n || x.oi >= x.raw ? n : (x.oi * n) / x.raw), down = (x: Side) => (x.raw === 0n ? n : (x.oi * n + x.raw - 1n) / x.raw);
    const [l, sh] = step >= 0n ? [up(s.long), -down(s.short)] : [-down(s.long), up(s.short)];
    return { mark, long: { ...s.long, k: s.long.k + l }, short: { ...s.short, k: s.short.k + sh } };
  };
  const hold = (s: S, long: Side, short: Side): S => ({ ...s, long: { ...long, k: s.long.k }, short: { ...short, k: s.short.k } });
  const setup = async (first: S) => {
    let t = T0, slot = 1000;
    const store = new LocalLeanStore(":memory:"), data = new MarketData(store.db, {}, [{ market: M }], () => t);
    await store.deps().insertLeanEvents([{ signature: "c", ix_index: 0, inner_index: 0, kind: "market_created", slab_address: M, actor: null, subject: null, amount: null, detail: {}, slot: 1, block_time: new Date(T0).toISOString() }]);
    const see = (s: S, ms = 4000) => {
      t += ms; slot += 10;
      const b = new Uint8Array(424), v = new DataView(b.buffer);
      b.set([..."MKTP"].map((x) => x.charCodeAt(0)));
      [[280, s.mark], [288, BigInt(slot)], [304, s.long.k], [312, s.short.k], [320, s.long.oi], [328, s.short.oi], [336, s.long.raw], [344, s.short.raw]].forEach(([o, x]) => v.setBigUint64(Number(o), BigInt(x), true));
      data.apply(M, { data: b, owner: "core" }, slot);
    };
    see(first, 0);
    return { see, wait: (ms: number) => { t += ms; }, stat: () => { const x = data.stats(true).markets[M] as any; return [x.funding8hE6, x.fundingPaidLast8hE6]; } };
  };

  it("longs cut to a half, everybody out, the price up 1 %: nobody paid", async () => {
    const a: S = { mark: C, long: side(50n, 100n), short: side(50n) }, x = await setup(a);
    x.see(price(hold(a, side(0n), side(0n)), 101_000_000n));
    expect(x.stat()).toEqual(["0", "0"]);
  });
  it("a dead long side, the price up 1 %, then cleared and opened again: nobody paid", async () => {
    const a: S = { mark: C, long: side(0n, 100n), short: side(0n) }, x = await setup(a);
    x.see(hold(price(a, 101_000_000n), side(100n), side(100n)));
    expect(x.stat()).toEqual(["0", "0"]);
  });
  it("the same for the shorts, with funding: what longs paid is read from the longs", async () => {
    const a: S = { mark: C, long: side(50n), short: side(50n, 100n) }, x = await setup(a);
    x.see(price(hold(a, side(0n), side(0n)), 101_000_000n));
    const b: S = { mark: C, long: side(60n), short: side(60n, 100n) }, y = await setup(b);
    y.see(price(b, 99_000_000n, 99_000_000n)); // longs pay 1 bp of 99
    expect([x.stat()[1], y.stat()[1]]).toEqual(["0", "100"]);
  });
  it("both sides cut anew: what was paid is not known, and says so for 8 h", async () => {
    const a: S = { mark: C, long: side(50n, 100n), short: side(50n) }, x = await setup(a);
    x.see(price(hold(a, side(40n, 100n), side(40n, 50n)), 101_000_000n));
    expect(x.stat()).toEqual([null, null]);
    const quiet: S = { mark: 101_000_000n, long: side(40n), short: side(40n) };
    x.see(quiet);
    for (let h = 1; h <= 7; h++) x.see(quiet, HOUR);
    expect(x.stat()[1]).toBeNull();
    x.see(quiet, HOUR); x.see(quiet, HOUR);
    expect(x.stat()[1]).toBe("0");
  });
  it("random lives, seen after every one or two steps: the sum the longs paid, or unknown", async () => {
    let seed = 7; const rnd = (n: number) => { seed = (seed * 1103515245 + 12345) & 0x7fffffff; return (seed >> 8) % n; };
    let known = 0;
    for (let life = 0; life < 300; life++) {
      let s: S = { mark: C, long: side(1_000_000n), short: side(1_000_000n) }, paid = 0, n = 0;
      const x = await setup(s);
      for (let step = 0; step < 12; step++) {
        const from = s;
        const move = () => { const empty = s.long.raw === 0n && s.short.raw === 0n, f = empty || !s.long.oi ? 0n : BigInt(rnd(200) - 100) * 1_000_000n, m = s.mark + BigInt(rnd(2_000_001) - 1_000_000); s = price(s, m, f); paid += Number(f * 100n) / Number(m); n++; };
        const trade = () => {
          const q = BigInt(1 + rnd(900_000)), w = rnd(5), o = s.long.oi;
          if (w === 0) s = hold(s, { ...s.long, oi: o + q, raw: s.long.raw + (s.long.oi ? (q * s.long.raw) / s.long.oi : q) }, { ...s.short, oi: o + q, raw: s.short.raw + (s.short.oi ? (q * s.short.raw) / s.short.oi : q) });
          else if (w === 1) s = hold(s, side(0n), side(0n));
          else if (w === 2 && o > q) s = hold(s, { ...s.long, oi: o - q }, { ...s.short, oi: o - q, raw: (s.short.raw * (o - q)) / o }); // a short closed against longs that are cut
          else if (w === 3) s = hold(s, { ...s.long, oi: 0n }, side(0n)); // the last of the longs' size cut away
          else if (w === 4 && !o) s = hold(s, side(q), side(q));
        };
        if (rnd(3)) { trade(); move(); } else move();
        if (s !== from) x.see(s);
      }
      const got = x.stat()[1];
      if (got !== null) { known++; expect(Math.abs(Number(got) - paid)).toBeLessThan(n * 3 + 1); }
    }
    expect(known).toBeGreaterThan(200);
  });
});

describe("the raw price of a PushFeed record", () => {
  it("PFR2 (576 bytes) is read, on a market whose relay names it", () => {
    const b = new Uint8Array(576), v = new DataView(b.buffer);
    b.set(Buffer.from("PFR2")); b.set(Buffer.from("PFDA"), 32); v.setBigUint64(8, 191_739n, true);
    expect(sourcePrice(b)).toBe(191_739n);
    v.setBigUint64(8, 0n, true);
    expect(sourcePrice(b)).toBeNull();
    v.setBigUint64(8, 191_739n, true);
    expect(sourcePrice(b.slice(0, 575))).toBeNull();
    b[3] = 0x31;
    expect(sourcePrice(b)).toBeNull();
  });
});
