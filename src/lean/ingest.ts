/**
 * Pull-based ingestion of Percolator-Lean transactions (no webhook, no Geyser): poll `getSignaturesForAddress` for the configured
 * program ids, fetch each transaction with `getTransaction` (jsonParsed, maxSupportedTransactionVersion 1: this repo's tests/tx-v1-readers.test.ts forbids 0, which answers -32015 for a v1 transaction) and hand it to the decoder /
 * recorder.
 *
 *   pnpm tsx src/lean/ingest.ts --rpc <url> --programs <json file> [--since <signature>] [--limit N] [--dry] [--no-head-state]
 *
 * `--programs` is a JSON object of arrays of program ids: { "core": [..], "vault": [..], "insurance": [..], "reward": [..],
 * "riskController": [..], "longTailVault": [..], "launcher": [..], "feedRelay": [..] } (only `core` is required) and optionally "dex": "<the
 * stack's Dex account>": with it, Core instructions of any other Dex are skipped (decode.ts "DEX SCOPE"); without it nothing is scoped.
 * `--dry` decodes and prints the rows and writes nothing (no database is needed). Without `--dry` the rows go through
 * `recordLeanTransaction` (needs the usual Supabase environment).
 *
 * NO PRE/POST ACCOUNT STATE. A standard RPC returns instruction data, logs and token balances, not the account bytes before and after
 * the transaction, so `states` is empty. What that costs (decode.ts, the "EVIDENCE RULES"):
 *   - decodes completely from ix data + logs + token balances: RiskController v8 trades / drains / splits / top-ups, Launcher v10
 *     (launch / activate / unverify / fee-split events), FeedRelay v3 (halt / register / retire / hold-not-active / crank price and
 *     funding units), Core deposits / withdrawals / insurance / buffer / reward claims (amount cross-checked per CPI), InitDex,
 *     InitPortfolio, CreateMarket parameters, StartWindDown, ResolveMarket, SetPortfolioMatcher, vault ops, companion log events.
 *   - written WITH A GAP: fees of fills (trades.fee = 0, flagged; RC fills fall back to a tradeFeeBps estimate when the market's
 *     CURRENT account is fetched, see `headState`), the market id of a created market, the amount of ClearDeadLeg / ClaimResolved,
 *     the account kind of CloseAccount.
 *   - NOT decoded, marked `unresolved` (and an `unresolved_fill` marker event for fills): Core Op 23 TradeWithMatcher (the executed
 *     price/size live only in the matcher ctx account), Core Op 12 Liquidate (size = victim leg PRE - POST; rewrite-v1: README.md, "Catching up"), and a bilateral Op 11
 *     with execPrice 0 (= at mark) unless the market's current mark is available.
 *   - RiskController FastFill (rewrite-v1) names the trader's seat, not the wallet. The wallet comes from the signed order, from an earlier transaction that names both,
 *     or from the seat account, read at most once per pass; when none of them has it the fill is `unresolved`.
 */
import fs from "node:fs";
import { decodeLeanTransaction } from "./decode.js";
import { CORE_OP, keyAt, readersOf } from "./layout.js";
import { PROP_AMM_CTX_SIZE, PROP_AMM_QUOTE, PropAmmOff, propAmmAnswer } from "./propAmm.js";
import { isSeatOf, walletInSeatAccount } from "./seats.js";
import { leanTxFromParsed, type ParsedTxResponseLike } from "./tx.js";
import type { AccountSnap, LeanDecoded, LeanPrograms, LeanTx, SeatLookup, StateReader } from "./types.js";
import type { LeanRecorderDeps, RecordLeanResult } from "../services/leanRecorder.js";

/** JSON-RPC transport: injectable so tests (and any other client library) need no network. */
export type RpcCall = (method: string, params: unknown[]) => Promise<any>;

export function httpRpc(url: string, fetchImpl: typeof fetch = fetch): RpcCall {
  let id = 0;
  return async (method, params) => {
    const res = await fetchImpl(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: ++id, method, params }) });
    if (!res.ok) throw new Error(`rpc ${method}: HTTP ${res.status}`);
    const j = (await res.json()) as { result?: unknown; error?: { code: number; message: string } };
    if (j.error) throw new Error(`rpc ${method}: ${j.error.code} ${j.error.message}`);
    return j.result;
  };
}

export const PROGRAM_KEYS = ["core", "vault", "insurance", "reward", "riskController", "longTailVault", "launcher", "feedRelay", "propAmm"] as const;

/** `{ core: [..], ... }` (the JSON file) -> LeanPrograms. */
export function programsFromJson(j: unknown): LeanPrograms {
  if (!j || typeof j !== "object") throw new Error("programs: expected a JSON object");
  const o = j as Record<string, unknown>;
  const out: Record<string, ReadonlySet<string>> = {};
  for (const k of PROGRAM_KEYS) {
    const v = o[k];
    if (v === undefined) continue;
    const arr = typeof v === "string" ? [v] : v;
    if (!Array.isArray(arr) || arr.some((x) => typeof x !== "string")) throw new Error(`programs.${k}: expected an array of base58 program ids`);
    out[k] = new Set(arr as string[]);
  }
  if (!out.core || out.core.size === 0) throw new Error("programs.core is required");
  if (o.dex !== undefined && (typeof o.dex !== "string" || !o.dex)) throw new Error("programs.dex: expected a base58 account address");
  const k = o.relayKUnitsFromSlot;
  if (k !== undefined && !(Number.isSafeInteger(k) && (k as number) >= 0)) throw new Error("programs.relayKUnitsFromSlot: expected a slot number");
  if (o.coreRules !== undefined && o.coreRules !== "rewrite-v1") throw new Error('programs.coreRules: only "rewrite-v1" (leave it out for the older Core)');
  return { ...out, ...(o.coreRules !== undefined ? { coreRules: "rewrite-v1" } : {}), ...(o.dex !== undefined ? { dex: o.dex as string } : {}), ...(k !== undefined ? { relayKUnitsFromSlot: k as number } : {}) } as unknown as LeanPrograms;
}

export function leanProgramIds(p: LeanPrograms): string[] {
  const s = new Set<string>();
  for (const k of PROGRAM_KEYS) if (k !== "propAmm") for (const id of (p as unknown as Record<string, ReadonlySet<string> | undefined>)[k] ?? []) s.add(id); // a matcher is reached through Core only
  return [...s];
}

export interface IngestOptions {
  rpc: RpcCall;
  programs: LeanPrograms;
  /** stop at this signature (exclusive): everything newer than it is ingested */
  since?: string;
  /** max signatures per program per call of getSignaturesForAddress (RPC maximum 1000) */
  limit?: number;
  /** pages of `limit` signatures per program (a safety bound on one run) */
  maxPages?: number;
  /** decode and return, write nothing */
  dry?: boolean;
  /** recorder writers; required unless `dry` */
  deps?: LeanRecorderDeps;
  /** after a first decode, fetch the CURRENT account of every market that has a fill row with an unknown fee, so RC fills can fall back to a tradeFeeBps estimate */
  headState?: boolean;
  commitment?: "confirmed" | "finalized";
  /** rewrite-v1: a matcher's answer, which only the caller can supply; asked when one is missing */
  extraStates?: (tx: LeanTx, first: LeanDecoded) => Promise<StateReader>;
  /** addresses whose signatures are listed (default: every configured program id). A persistent service lists the Dex account + the Launcher / RiskController programs: relay cranks and other keeper traffic touch only Core and the relay, so they are never fetched. */
  sourceAddresses?: string[];
  /** a signature the caller already ingested: not fetched, not decoded. While paging a source newest-first, the first page that contains a skipped signature is the last one fetched (everything older was ingested earlier), unless `reached` says how far to go. */
  skip?: (signature: string, slot: number) => boolean;
  /** the slot up to which the caller has read this source whole (null = not at all): its listing is paged until it is older than that. For a caller that reads some sources more often than others: a skipped signature may then be known from another source. */
  reached?: (source: string) => number | null;
  /** the slot of the newest signature this source has shown before (null = none). Its listing holds that signature: one that ends above it came from a node that does not know the page's `before`, or not the source. The pass then throws ListingCut and records nothing. */
  shown?: (source: string) => number | null;
  /** every signature that the sources listed in this pass, before anything is read or recorded (not called when the listing was truncated): throws if it cannot be all */
  onListed?: (signatures: ReadonlyMap<string, { slot: number; err: unknown }>, info: { covered: number; minSlot: number; maxSlot: number }) => void | Promise<void>;
  /** a page was listed */
  onPage?: () => void;
  /** stop the pass at the first fetch error (transactions are processed oldest first, so a later transaction is never recorded ahead of an earlier one that failed to load; the caller retries from there) */
  stopOnFetchError?: boolean;
  /** getTransaction calls kept in flight ahead of the transaction being recorded (default 1 = the old fetch-then-record loop). Recording stays strictly oldest first and one at a time; only the fetches overlap, so a pass over N transactions takes about N / fetchAhead round trips instead of N. */
  fetchAhead?: number;
  /** page through the whole listing (up to maxPages) instead of stopping at the first page that holds a `skip`ped signature (without effect where `reached` says how far to go). Needed when an earlier pass was cut short: its newest-first work would otherwise hide the older, unseen signatures. */
  pageToEnd?: boolean;
  /** if the listing was cut short by maxPages, process NOTHING and return truncated: a cut-short pass would record only the newest window and leave the older gap hidden under it. The caller then runs a pageToEnd pass. */
  abortIfTruncated?: boolean;
  /** a signature that failed on chain (nothing to decode): the caller can remember it so it is not listed again */
  onFailedOnChain?: (signature: string, slot: number) => void;
  /** called for every decoded transaction (the CLI prints from here); `aside` = found through its market, so perhaps in no source's listing */
  onDecoded?: (d: LeanDecoded, info: { signature: string; slot: number; aside?: true }) => void;
}

export interface IngestReport {
  /** signatures fetched, oldest first */
  signatures: string[];
  /** true when a source still had unseen signatures beyond `maxPages` pages (the pass did not reach what was ingested before) */
  truncated: boolean;
  /** per source, the slot of its newest signature (0 = none): what `reached` may say next time when nothing was truncated and nothing failed */
  listed: Map<string, number>;
  /** newest signature seen: pass it as `--since` next time */
  newest: string | null;
  failedOnChain: number;
  /** transactions that held at least one instruction of another Dex than `programs.dex` (skipped, counted once per transaction) */
  foreignDexTxs: number;
  /** transactions with an instruction skipped because the stack's ownership of its account is unknown (not proven foreign): retry / audit */
  ownerUnknownTxs: number;
  /** transactions with an instruction proven to belong to another Dex (a subset of foreignDexTxs) */
  provenForeignTxs: number;
  /** those instructions, per signature */
  ownerUnknown: Array<{ signature: string; program: string; op: number; account: string | null }>;
  fetchErrors: Array<{ signature: string; error: string; slot: number }>;
  trades: number;
  markets: number;
  events: number;
  lpVaultEvents: number;
  marketStatus: number;
  unresolved: Array<{ signature: string; op: string; reason: string; rowWritten: boolean }>;
  written: RecordLeanResult[];
}

const noState: StateReader = () => undefined;
/** how many transactions of a market back a StartWindDown is looked for when a clear is not known to follow one */
const WIND_DOWN_LOOKBACK = 100;

/** One pass over the configured programs. Idempotent: every writer dedupes on its own key, so re-running a window changes nothing. */
/** A listing that ended before it was back at what the same source had shown earlier: several nodes answer behind one address, and one of them is behind. */
export class ListingCut extends Error {
  constructor(readonly source: string, why: string) { super(`the listing of ${source} ${why}: a node that is behind`); }
}

export async function ingestLean(opts: IngestOptions): Promise<IngestReport> {
  const { rpc, programs } = opts;
  const { readMarket } = readersOf(programs.coreRules);
  const limit = Math.min(Math.max(opts.limit ?? 100, 1), 1000);
  const commitment = opts.commitment ?? "confirmed";
  const bySig = new Map<string, { slot: number; err: unknown }>();
  let truncated = false;
  const lists: string[][] = [], listed = new Map<string, number>(); // each source's signatures, newest first
  let covered = 0, minSlot = Infinity, maxSlot = 0;
  for (const program of opts.sourceAddresses ?? leanProgramIds(programs)) {
    let before: string | undefined;
    const own: string[] = [], to = opts.reached?.(program) ?? null, shown = opts.shown?.(program) || 0;
    let lowest = Infinity, reachedBottom = false;
    lists.push(own); listed.set(program, 0);
    for (let page = 0; page < (opts.maxPages ?? 10); page++) {
      const cfg: Record<string, unknown> = { limit, commitment };
      if (before) cfg.before = before;
      if (opts.since) cfg.until = opts.since;
      const list = (await rpc("getSignaturesForAddress", [program, cfg])) as Array<{ signature: string; slot: number; err: unknown }>;
      for (const s of list) { bySig.set(s.signature, { slot: s.slot, err: s.err }); own.push(s.signature); if (s.slot < minSlot) minSlot = s.slot; if (s.slot > maxSlot) maxSlot = s.slot; }
      if (page === 0 && list.length) listed.set(program, list[0].slot);
      if (list.length) lowest = list[list.length - 1].slot;
      opts.onPage?.();
      if (list.length < limit) { if (lowest > shown && shown) throw new ListingCut(program, `ends at slot ${lowest === Infinity ? "-" : lowest}, above ${shown}, which it has shown before`); reachedBottom = true; break; }
      if (opts.reached ? to !== null && lowest < to : !opts.pageToEnd && opts.skip && list.some((s) => opts.skip!(s.signature, s.slot))) break; // reached what an earlier pass ingested
      if (page === (opts.maxPages ?? 10) - 1) truncated = true;
      before = list[list.length - 1].signature;
    }
    if (!reachedBottom && lowest < Infinity) covered = Math.max(covered, lowest);
  }
  // oldest first: a market is created before it is activated, a fill follows its market
  if (truncated && opts.abortIfTruncated) return { signatures: [], truncated: true, listed, newest: null, failedOnChain: 0, foreignDexTxs: 0, ownerUnknownTxs: 0, provenForeignTxs: 0, ownerUnknown: [], fetchErrors: [], trades: 0, markets: 0, events: 0, lpVaultEvents: 0, marketStatus: 0, unresolved: [], written: [] };
  if (!truncated) await opts.onListed?.(bySig, { covered, minSlot, maxSlot });
  const ordered = oldestFirst(bySig, lists);
  const report: IngestReport = { signatures: [], truncated: false, listed, newest: null, failedOnChain: 0, foreignDexTxs: 0, ownerUnknownTxs: 0, provenForeignTxs: 0, ownerUnknown: [], fetchErrors: [], trades: 0, markets: 0, events: 0, lpVaultEvents: 0, marketStatus: 0, unresolved: [], written: [] };
  const lookbackDone = new Set<string>(); // markets whose lookback ran in this pass (a hit sets windDownSlot, so only misses matter)
  /** the newest successful StartWindDown of `market` before `before` (at most WIND_DOWN_LOOKBACK transactions of the market back; after a wind-down only clears and liquidations follow, so it is close): recorded like any other transaction */
  const recordEarlierWindDown = async (market: string, before: string, beforeSlot: number, headStates: StateReader): Promise<void> => {
    if (!opts.deps?.positionContext) return; // no position context (CLI path): a close row cannot be produced, so do not search
    if (opts.deps.positionContext.windDownSlot(market) != null) return;
    if (lookbackDone.has(market)) return; // already searched without a hit in this pass
    lookbackDone.add(market);
    const list = (await rpc("getSignaturesForAddress", [market, { limit: WIND_DOWN_LOOKBACK, before, commitment }])) as Array<{ signature: string; slot: number; err: unknown }>;
    for (const s of list) {
      if (s.err || s.slot >= beforeSlot) continue; // a same-slot StartWindDown is not told apart from one after the clear
      const r = (await rpc("getTransaction", [s.signature, { encoding: "jsonParsed", maxSupportedTransactionVersion: 1, commitment }])) as ParsedTxResponseLike | null;
      if (!r) return;
      const t = leanTxFromParsed(s.signature, r);
      if (!t.instructions.some((i) => programs.core.has(i.programId) && i.data[0] === CORE_OP.StartWindDown && i.accounts[0] === market)) continue;
      const { recordLeanTransaction } = await import("../services/leanRecorder.js");
      // the market is proven the stack's: the clear that named it was in scope (Core checked its dex), and its head state is passed so the decoder can read the dex field
      const own = opts.deps!.positionContext!;
      const deps = { ...opts.deps!, positionContext: { ...own, ownsAccount: (k: string) => k === market || own.ownsAccount?.(k) === true } };
      const rec = await recordLeanTransaction(t, programs, (k) => (k === market ? headStates(k) : undefined), deps);
      accumulate(report, rec.decoded);
      opts.onDecoded?.(rec.decoded, { signature: s.signature, slot: t.slot, aside: true });
      return;
    }
  };
  // the wallets of RiskController seats: learned in this pass (also from accounts read for it), else recorded by an earlier one. The decoder proves each before it uses it.
  const seats = new Map<string, string>(), seatRead = new Map<string, "done" | Error>();
  const walletOfSeat: SeatLookup = (seat) => seats.get(seat) ?? opts.deps?.walletOfSeat?.(seat) ?? null;
  /** Read the seat accounts that the fills of this transaction need: ONE request per seat and pass. Throws when the answer is no answer (request failed, endpoint behind the fill): the fill is then tried again, not given up. */
  const readSeats = async (tx: LeanTx, asks: NonNullable<LeanDecoded["unresolved"][number]["seat"]>[]): Promise<void> => {
    for (const a of asks) { const was = seatRead.get(a.address); if (was instanceof Error) throw was; }
    const ask = asks.filter((a, i) => !seatRead.has(a.address) && asks.findIndex((x) => x.address === a.address) === i);
    if (!ask.length) return;
    try {
      const res = (await rpc("getMultipleAccounts", [ask.map((a) => a.address), { encoding: "base64", commitment }])) as { context?: { slot?: number }; value: Array<{ data: [string, string]; owner: string } | null> };
      if (res.value.some((a) => !a) && (res.context?.slot ?? tx.slot) < tx.slot) throw new Error(`seat account read at slot ${res.context?.slot}, before the fill's ${tx.slot}`);
      ask.forEach((a, i) => {
        const acc = res.value[i], found = acc && acc.owner === a.rcProgram ? walletInSeatAccount(new Uint8Array(Buffer.from(acc.data[0], "base64"))) : null;
        // only a proven wallet is kept: a liquidation row has no pool at hand to prove it with later
        if (found && isSeatOf(a.address, a.rcProgram, found.rcCfg, found.wallet)) seats.set(a.address, found.wallet);
        seatRead.set(a.address, "done");
      });
    } catch (e) {
      const err = e instanceof Error ? e : new Error(String(e));
      for (const a of ask) seatRead.set(a.address, err);
      throw err;
    }
  };
  const ahead = Math.max(1, Math.floor(opts.fetchAhead ?? 1));
  type Fetched = { resp: ParsedTxResponseLike | null } | { error: unknown };
  const inflight = new Map<string, Promise<Fetched>>();
  const startFetch = (signature: string): Promise<Fetched> => {
    let p = inflight.get(signature);
    if (!p) { p = (async () => (await rpc("getTransaction", [signature, { encoding: "jsonParsed", maxSupportedTransactionVersion: 1, commitment }])) as ParsedTxResponseLike | null)().then((resp): Fetched => ({ resp }), (error): Fetched => ({ error })); inflight.set(signature, p); }
    return p;
  };
  for (let at = 0; at < ordered.length; at++) {
    const [signature, info] = ordered[at];
    if (ahead > 1) for (let j = at; j < ordered.length && j < at + ahead; j++) if (!ordered[j][1].err && !opts.skip?.(ordered[j][0], ordered[j][1].slot)) startFetch(ordered[j][0]); // only the fetches run ahead: the loop body below still records one transaction at a time, oldest first
    if (opts.skip?.(signature, info.slot)) continue;
    report.signatures.push(signature);
    report.newest = signature;
    if (info.err) {
      report.failedOnChain++;
      opts.onFailedOnChain?.(signature, info.slot);
      continue;
    }
    let resp: ParsedTxResponseLike | null;
    const got = await startFetch(signature); inflight.delete(signature);
    if ("error" in got) {
      const e = got.error;
      report.fetchErrors.push({ signature, slot: info.slot, error: e instanceof Error ? e.message : String(e) });
      if (opts.stopOnFetchError) break;
      continue;
    }
    resp = got.resp;
    if (!resp) {
      report.fetchErrors.push({ signature, slot: info.slot, error: "getTransaction returned null (not yet available or pruned)" });
      if (opts.stopOnFetchError) break;
      continue;
    }
    const tx = leanTxFromParsed(signature, resp);
    let states: StateReader = noState;
    if (opts.headState !== false) {
      let first = decodeLeanTransaction(tx, programs, noState, opts.deps?.positionContext, walletOfSeat);
      const unknownSeats = first.unresolved.map((u) => u.seat).filter((x): x is NonNullable<typeof x> => !!x);
      if (unknownSeats.length) {
        try { await readSeats(tx, unknownSeats); } catch (e) {
          report.fetchErrors.push({ signature, slot: info.slot, error: e instanceof Error ? e.message : String(e) });
          if (opts.stopOnFetchError) break;
          continue;
        }
        first = decodeLeanTransaction(tx, programs, noState, opts.deps?.positionContext, walletOfSeat);
      }
      // a ClearDeadLeg not known to follow a StartWindDown: that StartWindDown may have been sent as its own transaction, which touches only the market and is never listed
      const clears = first.events.filter((e) => e.kind === "dead_leg_cleared" && (e.detail as { wind_down?: boolean }).wind_down === false).map((e) => e.slab_address).filter((x): x is string => !!x);
      const need = [...new Set([...first.trades.filter((t) => (!t.is_liquidation || t.leg_index < 1000 /* a fill, not a position read from states */) && (t.fee === null || t.fee === 0)).map((t) => t.slab_address), ...clears])];
      if (need.length) states = await headStates(rpc, need, commitment);
      const matchers = first.unresolved.map((u) => u.matcher).filter((x): x is NonNullable<typeof x> => !!x);
      if (matchers.length) states = overlay(states, await matcherPostStates(rpc, programs, matchers, { signature, slot: tx.slot }, commitment));
      if (opts.extraStates && first.unresolved.some((u) => u.matcher)) states = overlay(states, await opts.extraStates(tx, first));
      if (!opts.dry && opts.deps) {
        for (const m of new Set(clears)) {
          const view = readMarket(states(m)?.post);
          if (!view || view.status === 0) continue; // still active now: it was active at the clear
          await recordEarlierWindDown(m, signature, tx.slot, states);
        }
      }
    }
    if (opts.dry || !opts.deps) {
      const d = decodeLeanTransaction(tx, programs, states, undefined, walletOfSeat);
      for (const s of d.seats) seats.set(s.seat, s.wallet);
      accumulate(report, d);
      opts.onDecoded?.(d, { signature, slot: tx.slot });
    } else {
      const { recordLeanTransaction } = await import("../services/leanRecorder.js");
      const record = async () => {
        const r = await recordLeanTransaction(tx, programs, states, opts.deps!, { walletOfSeat });
        for (const s of r.decoded.seats) seats.set(s.seat, s.wallet);
        report.written.push(r);
        accumulate(report, r.decoded);
        opts.onDecoded?.(r.decoded, { signature, slot: tx.slot }); // marks the signature seen: inside the same database transaction as its rows
      };
      await (opts.deps.transaction ? opts.deps.transaction(record) : record());
    }
  }
  report.truncated = truncated;
  return report;
}

/**
 * By slot; inside a slot, an order that every source's own listing agrees with (getSignaturesForAddress lists newest first, also inside one slot). The listings are read one after the other, so a signature
 * of two sources may stand differently in them only when the chain forked in between: then the first source's order is taken. Two transactions that no source has in common have no known order.
 */
function oldestFirst<T extends { slot: number }>(bySig: ReadonlyMap<string, T>, lists: readonly (readonly string[])[]): [string, T][] {
  const slots = new Map<number, string[]>(), shared = new Map<number, Set<string>[]>(); // per slot its signatures; where there are several: each source's own, oldest first
  for (const [s, { slot }] of bySig) { const l = slots.get(slot); if (l) l.push(s); else slots.set(slot, [s]); }
  lists.forEach((l, i) => { for (let j = l.length - 1; j >= 0; j--) {
    const { slot } = bySig.get(l[j])!;
    if (slots.get(slot)!.length < 2) continue;
    const of = shared.get(slot) ?? lists.map(() => new Set<string>());
    of[i].add(l[j]); shared.set(slot, of);
  } });
  const out: [string, T][] = [];
  for (const slot of [...slots.keys()].sort((a, b) => a - b)) {
    let of = (shared.get(slot) ?? [new Set(slots.get(slot))]).filter((l) => l.size);
    while (of.length) {
      const heads = of.map((l) => l.values().next().value!), next = heads.find((h) => of.every((l, i) => heads[i] === h || !l.has(h))) ?? heads[0];
      for (const l of of) l.delete(next);
      out.push([next, bySig.get(next)!]);
      of = of.filter((l) => l.size);
    }
  }
  return out;
}

function accumulate(rep: IngestReport, d: LeanDecoded): void {
  if (d.foreignDex > 0) rep.foreignDexTxs++;
  if (d.foreignDex - d.ownerUnknown.length > 0) rep.provenForeignTxs++;
  if (d.ownerUnknown.length > 0) rep.ownerUnknownTxs++;
  for (const u of d.ownerUnknown) rep.ownerUnknown.push({ signature: d.signature, program: u.program, op: u.op, account: u.account });
  rep.trades += d.trades.length;
  rep.markets += d.markets.length;
  rep.events += d.events.length;
  rep.lpVaultEvents += d.lpVaultEvents.length;
  rep.marketStatus += d.marketStatus.length;
  for (const u of d.unresolved) rep.unresolved.push({ signature: d.signature, op: u.op, reason: u.reason, rowWritten: u.rowWritten });
}

/** The CURRENT bytes of `accounts` as the `post` snapshot (a later state than the transaction: the decoder only trusts it where the
 *  evidence rule allows a later state: immutable parameters such as tradeFeeBps, and the matcher ctx whose `seq` is checked). */
async function headStates(rpc: RpcCall, accounts: string[], commitment: string): Promise<StateReader> {
  const res = (await rpc("getMultipleAccounts", [accounts, { encoding: "base64", commitment }])) as { value: Array<{ data: [string, string] } | null> };
  const m = new Map<string, AccountSnap>();
  res.value.forEach((a, i) => {
    if (a) m.set(accounts[i], { post: new Uint8Array(Buffer.from(a.data[0], "base64")) });
  });
  return (k) => m.get(k);
}

/** how many of a matcher owner's latest transactions are searched for a change of the settings */
const OWNER_LOOKBACK = 100;
/**
 * rewrite-v1 matcher trades: the executed price and size exist only in the matcher's account, and the next trade overwrites them. Two proofs:
 *   1. this transaction is still the newest that names the account: its bytes now are the bytes the transaction left (account read FIRST, listing
 *      second, so a later write, and anybody may call a matcher directly, shows up and the read is not used);
 *   2. the matcher is the configured PropAMM and its settings did not change since: every change is signed by the account's owner, so the owner's
 *      transactions from this slot on are read and none may call the matcher with anything but a quote. The answer is then recomputed.
 * Neither holds = no state = no row (`unresolved`).
 */
async function matcherPostStates(rpc: RpcCall, programs: LeanPrograms, asks: NonNullable<LeanDecoded["unresolved"][number]["matcher"]>[], at: { signature: string; slot: number }, commitment: string): Promise<StateReader> {
  const read = await headStates(rpc, [...new Set(asks.map((a) => a.ctx))], commitment);
  const proven = new Map<string, Uint8Array>();
  for (const a of asks) {
    const now = read(a.ctx)?.post;
    if (!now) continue;
    const newest = (await rpc("getSignaturesForAddress", [a.ctx, { limit: 1, commitment }])) as Array<{ signature: string }>;
    if (newest[0]?.signature === at.signature) proven.set(a.ctx, now);
    else if (programs.propAmm?.has(a.program) && now.length === PROP_AMM_CTX_SIZE && (await settingsUnchanged(rpc, a, keyAt(now, PropAmmOff.owner), at, commitment))) {
      const answer = propAmmAnswer(now, a.request);
      if (answer) proven.set(a.ctx, answer);
    }
  }
  return (k) => (proven.has(k) ? { post: proven.get(k) } : undefined);
}
async function settingsUnchanged(rpc: RpcCall, a: { ctx: string; program: string }, owner: string, at: { signature: string; slot: number }, commitment: string): Promise<boolean> {
  const list = (await rpc("getSignaturesForAddress", [owner, { limit: OWNER_LOOKBACK, commitment }])) as Array<{ signature: string; slot: number; err: unknown }>;
  if (list.length === OWNER_LOOKBACK && list[list.length - 1].slot >= at.slot) return false; // the listing does not reach back to the trade
  for (const s of list) {
    if (s.err || s.slot < at.slot || s.signature === at.signature) continue;
    const r = (await rpc("getTransaction", [s.signature, { encoding: "jsonParsed", maxSupportedTransactionVersion: 1, commitment }])) as ParsedTxResponseLike | null;
    if (!r) return false;
    const t = leanTxFromParsed(s.signature, r);
    const all = t.instructions.flatMap((i) => [i, ...i.inner]);
    if (all.some((x) => x.programId === a.program && x.accounts[0] === a.ctx && x.data[0] !== PROP_AMM_QUOTE)) return false;
  }
  return true;
}
const overlay = (base: StateReader, top: StateReader): StateReader => (k) => top(k) ?? base(k);

// ---------------------------------------------------------------------------------------------------------------- CLI
function parseArgs(argv: string[]): Record<string, string | boolean> {
  const out: Record<string, string | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (!a.startsWith("--")) continue;
    const k = a.slice(2);
    const next = argv[i + 1];
    if (next === undefined || next.startsWith("--")) out[k] = true;
    else {
      out[k] = next;
      i++;
    }
  }
  return out;
}

export async function main(argv: string[]): Promise<number> {
  const a = parseArgs(argv);
  if (typeof a.rpc !== "string" || typeof a.programs !== "string") {
    console.error("usage: tsx src/lean/ingest.ts --rpc <url> --programs <json file> [--since <signature>] [--limit N] [--dry] [--no-head-state]");
    return 2;
  }
  const programs = programsFromJson(JSON.parse(fs.readFileSync(a.programs, "utf8")));
  const dry = a.dry === true;
  let deps: LeanRecorderDeps | undefined;
  if (!dry) deps = await (await import("../services/leanRecorder.js")).defaultLeanRecorderDeps();
  const report = await ingestLean({
    rpc: httpRpc(a.rpc),
    programs,
    since: typeof a.since === "string" ? a.since : undefined,
    limit: typeof a.limit === "string" ? Number(a.limit) : undefined,
    dry,
    deps,
    headState: a["no-head-state"] !== true,
    onDecoded: dry
      ? (d) => {
          if (d.trades.length || d.markets.length || d.events.length || d.lpVaultEvents.length || d.marketStatus.length || d.unresolved.length) console.log(JSON.stringify(d));
        }
      : undefined,
  });
  console.error(
    `signatures ${report.signatures.length} (failed on chain ${report.failedOnChain}, fetch errors ${report.fetchErrors.length}); trades ${report.trades}, markets ${report.markets}, events ${report.events}, lp_vault_events ${report.lpVaultEvents}, listing changes ${report.marketStatus}, unresolved ${report.unresolved.length}; newest ${report.newest ?? "-"}`,
  );
  return report.fetchErrors.length ? 1 : 0;
}

if (process.argv[1] && /[\\/]ingest\.(ts|js)$/.test(process.argv[1])) {
  main(process.argv.slice(2)).then((c) => process.exit(c), (e) => {
    console.error(e instanceof Error ? e.message : e);
    process.exit(1);
  });
}
