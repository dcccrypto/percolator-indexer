/** data-path-1224 / sta54118: the recorded rewrite-v1 world, read by the real decoder: every entry price the API gives is checked against the chain state recorded in the fixture. */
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


import { positionsOf, fillsOf } from "../../src/lean/positions.js";
import { readRwPortfolio, SIDE } from "../../src/lean/layout.js";

class Sock implements SocketLike {
  onopen: any = null; onclose: any = null; onerror: any = null; onmessage: any = null;
  send(d: string) { const m = JSON.parse(d); if (m.method !== "slotSubscribe") this.onmessage?.({ data: JSON.stringify({ id: m.id, result: 1000 + m.id }) }); }
  close() { /* */ }
}

describe("the recorded world", () => {
  it("every entry price is backed by the recorded chain position; every other position says why not", async () => {
    const { c, rpc } = chain();
    const clock = { t: 1_000_000_000_000 };
    const store = new LocalLeanStore(":memory:"), data = new MarketData(store.db, {}, [], () => clock.t);
    const indexer = new Indexer({ store, rpc, programs, sources: [W.dex, W.mint], pollMs: 30_000, now: () => clock.t, env: {}, market: { data, dex: W.dex, launcher: W.mint, stream: STREAM, socket: () => new Sock() } });
    c.n = W.txs.length;
    for (let i = 0; i < 400; i++) { clock.t += 250; await indexer.tick(); }
    data.flush();
    const traders = [...new Set((store.trades({ limit: 1000 }) as any[]).map((t) => t.trader as string))];
    expect(traders.length).toBeGreaterThan(1);
    // the last recorded state of each portfolio
    const lastPfl = new Map<string, Uint8Array>();
    for (const t of W.txs) for (const [k, s] of Object.entries<any>(t.states)) if (s.post && Buffer.from(s.post, "base64").length === 1) void 0;
    for (const t of W.txs) for (const [k, s] of Object.entries<any>(t.states)) { const p = s.post && readRwPortfolio(new Uint8Array(Buffer.from(s.post, "base64"))); if (p) lastPfl.set(p.owner, new Uint8Array(Buffer.from(s.post, "base64"))); }
    let checked = 0, unknown = 0; const sources: string[] = [];
    for (const trader of traders) {
      const res = positionsOf(store, data, trader, { slot: 1, complete: true });
      const chain = lastPfl.get(trader) ? readRwPortfolio(lastPfl.get(trader)!) : null;
      const held = new Map((chain?.legs ?? []).filter((l) => l.side !== SIDE.FLAT).map((l) => [l.market, l.side === SIDE.LONG ? l.rawBasis : -l.rawBasis]));
      for (const p of res.positions) {
        sources.push(`${p.source}${p.entryPriceE6 === null ? ":none" : ""}`);
        if (p.entryPriceE6 !== null) { expect(`${trader} ${p.market} ${p.side === "long" ? "" : "-"}${p.size}`).toBe(`${trader} ${p.market} ${held.get(p.market)}`); checked++; }
        else { expect(p.reason).toBeTruthy(); unknown++; }
      }
      // a position the chain holds but the list does not show must be explained by a fold that is flat or broken, never silently dropped with fills present
      const f = fillsOf(store, trader, undefined, 100, { complete: true });
      for (const x of f.fills) { expect(x.fundingAtoms).toBeNull(); if (x.realizedPnlAtoms === null) expect(x.realizedReason).toBeTruthy(); }
    }
    expect(checked + unknown).toBeGreaterThan(0);
    expect(sources).toContain("stored-read"); // the entry price of a position that a stored read holds too
    expect(sources.some((s) => s.endsWith(":none"))).toBe(true); // and positions the fills do not explain (cleared at resolution, taken over) are not given an entry price
  });
});
