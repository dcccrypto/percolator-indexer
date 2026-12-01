/**
 * SCRATCH differential harness (J-20261201-IDX-DIFF-REPORT-TWOMARKETSWEEPCROSSPATH). Not for merge.
 *
 * Feeds the same transaction through the three REAL ingestion entry points and captures what each would write:
 *   poll    TradeIndexerPolling.processTransaction, once per polled (registry, unblocked) slab, programIds = getProgramIds()
 *   stream  EventStreamService.handle via a fake Atlas socket, knownSlabs = registry, programId = the 6kpg wrapper
 *   webhook webhookRoutes(discovery).fetch POST, payload = enhancedFromParsedTx(chain tx) + logMessages, REAL txsFromChain
 *           over a getParsedTransactions mock that returns the chain tx
 * DB writers (insertV22Events, insertTradeRows) are captured; everything else is the real code.
 * Then diffs v22_events keys (signature, ix_index, inner_index) and trades keys (tx_signature, asset_index, leg_index), and the
 * rows under them, path by path; and simulates the union a DB with ignoreDuplicates upserts would hold (double count check).
 */
import { beforeEach, describe, expect, it, vi } from "vitest";
import { readFileSync, writeFileSync } from "node:fs";
import { PublicKey } from "@solana/web3.js";

const H = vi.hoisted(() => ({
  W: "6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM",
  W18: "ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB",
  blocked: new Set<string>(),
  v22: [] as any[],
  trades: [] as any[],
  chainTx: new Map<string, any>(),
}));
vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return {
    ...actual,
    config: { ...actual.config, allProgramIds: [H.W18, H.W], webhookSecret: "s3cret" },
    eventBus: { publish: vi.fn(), emit: vi.fn(), on: vi.fn() },
    getConnection: vi.fn(() => ({
      getAccountInfo: vi.fn(async () => null),
      getParsedTransactions: vi.fn(async (sigs: string[]) => sigs.map((s) => H.chainTx.get(s) ?? null)),
      getParsedTransaction: vi.fn(async (s: string) => H.chainTx.get(s) ?? null),
    })),
    withRetry: vi.fn(async (fn: () => Promise<unknown>) => fn()),
    captureException: vi.fn(),
  };
});
vi.mock("../../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: vi.fn(async () => undefined), assertSkippedSignatureSinkReady: vi.fn() }));
vi.mock("../../src/db/insertTradeRow.js", () => ({
  tradeKey: (r: any) => `${r.tx_signature}|${r.asset_index}|${r.leg_index}`,
  insertTradeRow: vi.fn(async (r: any) => { H.trades.push(r); return true; }),
  insertTradeRows: vi.fn(async (rows: any[]) => { H.trades.push(...rows); return rows; }),
}));
vi.mock("../../src/db/storedLegs.js", async (orig) => ({ ...(await orig<typeof import("../../src/db/storedLegs.js")>()), fetchStoredLegs: vi.fn(async () => []), fetchStoredLegsMany: vi.fn(async () => null) }));
vi.mock("../../src/db/insertV22Events.js", async (orig) => ({
  ...(await orig<typeof import("../../src/db/insertV22Events.js")>()),
  insertV22Events: vi.fn(async (rows: any[]) => { H.v22.push(...rows); return rows.length; }),
  insertV22EventsWithRetry: vi.fn(async (rows: any[]) => { H.v22.push(...rows); return rows.length; }),
}));
vi.mock("../../src/blocklist.js", async (orig) => {
  const actual = await orig<typeof import("../../src/blocklist.js")>();
  return { ...actual, isBlockedSlab: (s: string | null | undefined) => (s != null && H.blocked.has(s)) || actual.isBlockedSlab(s) };
});
vi.mock("../../src/parsers/lotScale.js", async (orig) => {
  const actual = await orig<typeof import("../../src/parsers/lotScale.js")>();
  return { ...actual, resolveLotExp: async (s: string, a: number) => actual.knownLotExp(s, a) ?? 0 };
});

import { TradeIndexerPolling } from "../../src/services/TradeIndexer.js";
import { EventStreamService } from "../../src/services/EventStreamService.js";
import { webhookRoutes } from "../../src/routes/webhook.js";
import { enhancedFromParsedTx, resetChainTxMemo } from "../../src/lib/webhookChainTx.js";
import { encodeBase58 } from "../../src/lib/base58.js";
import { resetMarketLayoutNotes } from "../../src/layout/marketVersions.js";
import { resetLogEventStats } from "../../src/parsers/v22FillEvents.js";

const { W, W18 } = H;
const FX = JSON.parse(readFileSync(new URL("../fixtures/synth-sweep-2mkt.json", import.meta.url), "utf8"));
const EX = JSON.parse(readFileSync(new URL("../fixtures/v22-fill-events-doc-examples.json", import.meta.url), "utf8")).examples as Record<string, { b64: string }>;
const A = "6TfAsNSi8dNdNCr4FQnXUmV9aUHD8ciz25gLR1MVVpUa";
const B = "7f52gFQcdhGBorp1DmuThCQ1wiPVMozEW7mTVq37ULbj";
const C = new PublicKey(new Uint8Array(32).fill(9)).toBase58();
const D = new PublicKey(new Uint8Array(32).fill(11)).toBase58();
const ROUTER = new PublicKey(new Uint8Array(32).fill(13)).toBase58();
const PORT_C = new PublicKey(new Uint8Array(32).fill(21)).toBase58();
const PORT_D = new PublicKey(new Uint8Array(32).fill(23)).toBase58();
const CRANK_DATA: string = FX.tx.transaction.message.instructions[16].data;
const sigOf = (n: number) => encodeBase58(new Uint8Array(64).fill(40 + n));

const b64 = (s: string) => Uint8Array.from(Buffer.from(s, "base64"));
const tok = (b: Uint8Array) => Buffer.from(b).toString("base64");
const toks = (lm: string[]) => lm.filter((l) => l.startsWith("Program data: ")).map((l) => l.slice(14));
const [TOK_A, TOK_B] = toks(FX.tx.meta.logMessages);
/** Rewrite an event token's market (bytes 3..35) and optionally the portfolio/taker (35..67). */
function retarget(t: string, market: string, actor?: string): string {
  const b = b64(t);
  b.set(new PublicKey(market).toBytes(), 3);
  if (actor) b.set(new PublicKey(actor).toBytes(), 35);
  return tok(b);
}
const frame = (pid: string, data: string[], depth = 1) => [`Program ${pid} invoke [${depth}]`, ...data.map((d) => `Program data: ${d}`), `Program ${pid} consumed 1 of 2 compute units`, `Program ${pid} success`];
type Ix = { programId: string; accounts: string[]; data: string };
const crank = (pid: string, market: string, actor = "2CgnsmUkSEHeaJSYGkPe56JPAxsM713fw6ak3gRF9p6g"): Ix => ({ programId: pid, accounts: [actor, market, "AdNZqnMDAVkXXYGfD6wQTDbuDA6fho2kELGavEQcAN21"], data: CRANK_DATA });

/** The base fixture's instructions + logs as (ix, logs) pairs, so fixtures can insert/append instructions with their frames. */
function baseParts(): Array<{ ix: Ix; logs: string[] }> {
  const ixs: Ix[] = FX.tx.transaction.message.instructions;
  const lm: string[] = FX.tx.meta.logMessages;
  const out: Array<{ ix: Ix; logs: string[] }> = [];
  let i = 0;
  for (const ix of ixs) {
    const start = i;
    i++; // invoke [1]
    while (!(lm[i].startsWith(`Program ${ix.programId} success`) && !lm[i].includes("invoke"))) i++;
    i++;
    out.push({ ix, logs: lm.slice(start, i) });
  }
  if (i !== lm.length) throw new Error(`base fixture split: ${i} != ${lm.length}`);
  return out;
}

interface Fixture { name: string; parts: Array<{ ix: Ix; logs: string[]; inner?: Ix[] }>; registry: string[]; blocked?: string[] }
function fixtures(): Fixture[] {
  const base = baseParts();
  const third = { ix: crank(W, C, PORT_C), logs: frame(W, [retarget(TOK_B, C, PORT_C)]) };
  const fillA = retarget(EX.fill_clipped_tradecpi.b64, A);
  const fillIx: Ix = { programId: W, accounts: ["AdNZqnMDAVkXXYGfD6wQTDbuDA6fho2kELGavEQcAN21", A], data: encodeBase58(new Uint8Array([10, 0, 0, 0])) };
  const cpiLogs = [`Program ${ROUTER} invoke [1]`, ...frame(W, [TOK_A], 2), ...frame(W, [TOK_B.length ? retarget(TOK_B, B) : TOK_B], 2), `Program ${ROUTER} consumed 9 of 10 compute units`, `Program ${ROUTER} success`];
  return [
    { name: "F1 synthetic 2-market sweep (A,B)", parts: base, registry: [A, B] },
    { name: "F2 3-market sweep (A,B,C)", parts: [...base, third], registry: [A, B, C] },
    { name: "F3 3-market sweep, B blocked, C unknown", parts: [...base, third], registry: [A, B], blocked: [B] },
    { name: "F3b 3-market sweep, A blocked (first event gated), C unknown", parts: [...base, third], registry: [A, B], blocked: [A] },
    { name: "F4 fill + liquidation same asset (A asset 0), fill AFTER liq", parts: [...base, { ix: fillIx, logs: frame(W, [fillA]) }], registry: [A, B] },
    { name: "F4b fill + liquidation same asset, fill BEFORE liqs", parts: [{ ix: fillIx, logs: frame(W, [fillA]) }, ...base], registry: [A, B] },
    { name: "F5 mixed wrappers: ETDLAd crank liquidation on D first, then 6kpg sweep", parts: [{ ix: crank(W18, D, PORT_D), logs: frame(W18, [retarget(TOK_A, D, PORT_D)]) }, ...base], registry: [A, B, D] },
    { name: "F6 router CPI: A and B liquidated inside ONE top-level ix", parts: [{ ix: { programId: ROUTER, accounts: [A, B], data: encodeBase58(new Uint8Array([1])) }, logs: cpiLogs, inner: [crank(W, A), crank(W, B)] }], registry: [A, B] },
  ];
}

function buildTx(f: Fixture, sig: string) {
  const instructions = f.parts.map((p) => p.ix);
  const innerInstructions = f.parts.flatMap((p, i) => (p.inner ? [{ index: i, instructions: p.inner }] : []));
  return { slot: FX.tx.slot, blockTime: FX.tx.blockTime, meta: { err: null, logMessages: f.parts.flatMap((p) => p.logs), innerInstructions }, transaction: { signatures: [sig], message: { accountKeys: [], instructions } } };
}
const hydrateIx = (ix: Ix) => ({ ...ix, programId: new PublicKey(ix.programId), accounts: ix.accounts.map((a) => new PublicKey(a)) });
function hydrate(tx: ReturnType<typeof buildTx>) {
  return {
    ...tx,
    meta: { ...tx.meta, innerInstructions: tx.meta.innerInstructions.map((g) => ({ index: g.index, instructions: g.instructions.map(hydrateIx) })) },
    transaction: { ...tx.transaction, message: { ...tx.transaction.message, instructions: tx.transaction.message.instructions.map(hydrateIx) } },
  };
}

type Capture = { v22: any[]; trades: any[]; status?: number };
const take = (): Capture => { const c = { v22: [...H.v22], trades: [...H.trades] }; H.v22.length = 0; H.trades.length = 0; return c; };

async function runPoll(f: Fixture, sig: string): Promise<Capture> {
  const tx = hydrate(buildTx(f, sig));
  for (const slab of f.registry) {
    if (f.blocked?.includes(slab)) continue; // a blocked market is not polled (and the gate would refuse it anyway)
    await (new TradeIndexerPolling() as any).processTransaction(tx, sig, slab, new Set([W18, W]), { earlier: new Set(), incomplete: false }).catch((e: unknown) => console.warn("poll threw", String(e)));
  }
  return take();
}
async function runStream(f: Fixture, sig: string): Promise<Capture> {
  const listeners: Array<(m: unknown) => unknown> = [];
  const ws = { sub: () => {}, onNotification: (cb: (m: unknown) => void) => listeners.push(cb), close: () => {}, get isOpen() { return true; } };
  const svc = new EventStreamService({ ws: ws as any, programId: W, connection: { getAccountInfo: vi.fn(async () => null) } as any, autoIndex: true, knownSlabs: f.registry });
  await svc.start();
  const tx = { signature: sig, ...buildTx(f, sig) };
  for (const l of listeners) await (l as any)({ jsonrpc: "2.0", method: "transactionNotification", params: { result: tx, subscription: 1 } });
  await new Promise((r) => setTimeout(r, 50));
  (svc as any).stop?.();
  return take();
}
async function runWebhook(f: Fixture, sig: string): Promise<Capture> {
  resetChainTxMemo();
  const chain = hydrate(buildTx(f, sig));
  H.chainTx.set(sig, chain);
  const payload = enhancedFromParsedTx(sig, chain as any)!;
  const discovery = { getMarkets: () => new Map(f.registry.map((m) => [m, {}])) };
  const res = await webhookRoutes(discovery).fetch(new Request("http://x/webhook/trades", { method: "POST", headers: { "content-type": "application/json", authorization: "s3cret" }, body: JSON.stringify([payload]) }));
  return { ...take(), status: res.status };
}

const evKey = (r: any) => `${r.signature}|${r.ix_index}|${r.inner_index}`;
const trKey = (r: any) => `${r.tx_signature}|${r.asset_index}|${r.leg_index}`;
/** What an ignoreDuplicates upsert keeps: first row per key. */
const upsert = (rows: any[], key: (r: any) => string) => { const m = new Map<string, any>(); for (const r of rows) if (!m.has(key(r))) m.set(key(r), r); return m; };
const norm = (r: any) => JSON.stringify(r, Object.keys(r).sort());
/** The logical identity of an event independent of its key: what a reader would count twice. */
const evIdent = (r: any) => `${r.kind}|${r.slab_address}|${r.asset_index}|${r.actor}|${r.amount}|${r.detail?.reason ?? ""}`;
const trIdent = (r: any) => `${r.slab_address}|${r.trader}|${r.asset_index}|${r.is_liquidation}|${r.side}|${r.size}`;

const report: any[] = [];
beforeEach(() => { H.v22.length = 0; H.trades.length = 0; H.blocked.clear(); resetMarketLayoutNotes(); resetLogEventStats(); });

describe("sweep cross-path differential", () => {
  const fx = fixtures();
  for (const [n, f] of fx.entries()) {
    it(f.name, async () => {
      for (const b of f.blocked ?? []) H.blocked.add(b);
      const sig = sigOf(n);
      const paths: Record<string, Capture> = { poll: await runPoll(f, sig), stream: await runStream(f, sig), webhook: await runWebhook(f, sig) };
      const out: any = { fixture: f.name, perPath: {}, diffs: [], union: {} };
      for (const [p, c] of Object.entries(paths)) {
        out.perPath[p] = {
          status: c.status,
          v22: c.v22.filter((r) => r.detail?.source === "log").map((r) => ({ key: evKey(r), ident: evIdent(r) })),
          v22Ix: c.v22.filter((r) => r.detail?.source !== "log").length,
          trades: c.trades.map((r) => ({ key: trKey(r), ident: trIdent(r) })),
        };
      }
      const names = Object.keys(paths);
      for (let i = 0; i < names.length; i++) for (let j = i + 1; j < names.length; j++) {
        const [p, q] = [names[i], names[j]];
        for (const [tbl, key] of [["v22", evKey], ["trades", trKey]] as const) {
          const mp = upsert((paths[p] as any)[tbl], key), mq = upsert((paths[q] as any)[tbl], key);
          for (const k of new Set([...mp.keys(), ...mq.keys()])) {
            const a = mp.get(k), b = mq.get(k);
            if (!a || !b) out.diffs.push({ tbl, pair: `${p}/${q}`, key: k, only: a ? p : q, ident: (tbl === "v22" ? evIdent : trIdent)(a ?? b) });
            else if (norm(a) !== norm(b)) {
              const fields = [...new Set([...Object.keys(a), ...Object.keys(b)])].filter((x) => JSON.stringify(a[x]) !== JSON.stringify(b[x]));
              out.diffs.push({ tbl, pair: `${p}/${q}`, key: k, fields, a: Object.fromEntries(fields.map((x) => [x, a[x]])), b: Object.fromEntries(fields.map((x) => [x, b[x]])) });
            }
          }
        }
      }
      // Union across all three paths through the upsert: any logical event stored twice is a double count.
      for (const [tbl, key, ident] of [["v22", evKey, evIdent], ["trades", trKey, trIdent]] as const) {
        const all = upsert(names.flatMap((p) => (paths[p] as any)[tbl]), key);
        const count = new Map<string, number>();
        for (const r of all.values()) count.set(ident(r), (count.get(ident(r)) ?? 0) + 1);
        const maxSingle = new Map<string, number>();
        for (const p of names) { const c = new Map<string, number>(); for (const r of upsert((paths[p] as any)[tbl], key).values()) c.set(ident(r), (c.get(ident(r)) ?? 0) + 1); for (const [k, v] of c) maxSingle.set(k, Math.max(maxSingle.get(k) ?? 0, v)); }
        out.union[tbl] = { rows: all.size, doubled: [...count].filter(([k, v]) => v > (maxSingle.get(k) ?? 0)).map(([k, v]) => ({ ident: k, union: v, maxSinglePath: maxSingle.get(k) })) };
      }
      report.push(out);
      writeFileSync(process.env.SWEEPDIFF_OUT ?? "/tmp/sweepdiff.json", JSON.stringify(report, null, 2));
      expect(true).toBe(true);
    });
  }
});
