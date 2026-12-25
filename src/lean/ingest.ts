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
 *     price/size live only in the matcher ctx account), Core Op 12 Liquidate (size = victim leg PRE - POST), and a bilateral Op 11
 *     with execPrice 0 (= at mark) unless the market's current mark is available.
 */
import fs from "node:fs";
import { decodeLeanTransaction } from "./decode.js";
import { CORE_OP, POSITION_CHANGING_OPS, RwReqOff, keyAt, readersOf, u64 } from "./layout.js";
import { PROP_AMM_CTX_SIZE, PROP_AMM_QUOTE, PropAmmOff, propAmmAnswer } from "./propAmm.js";
import { keyString, leanTxFromParsed, type ParsedTxResponseLike } from "./tx.js";
import type { AccountSnap, LeanDecoded, LeanPrograms, LeanTx, StateReader } from "./types.js";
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
  /** rewrite-v1: account states only the caller can supply (the portfolio before a liquidation); asked when a Liquidate / Takeover is unresolved without them */
  extraStates?: (tx: LeanTx, first: LeanDecoded) => Promise<StateReader>;
  /** rewrite-v1: the earliest bytes of a matcher account the caller saw (websocket, samples) that carry this answer number, in slot `from` or later, with the slot they were read at */
  matcherSeen?: (ctx: string, from: number, number: bigint) => { slot: number; data: Uint8Array } | null;
  /** addresses whose signatures are listed (default: every configured program id). A persistent service lists the Dex account + the Launcher / RiskController programs: relay cranks and other keeper traffic touch only Core and the relay, so they are never fetched. */
  sourceAddresses?: string[];
  /** a signature the caller already ingested: not fetched, not decoded. While paging a source newest-first, the first page that contains a skipped signature is the last one fetched (everything older was ingested earlier). */
  skip?: (signature: string) => boolean;
  /** stop the pass at the first fetch error (transactions are processed oldest first, so a later transaction is never recorded ahead of an earlier one that failed to load; the caller retries from there) */
  stopOnFetchError?: boolean;
  /** getTransaction calls kept in flight ahead of the transaction being recorded (default 1 = the old fetch-then-record loop). Recording stays strictly oldest first and one at a time; only the fetches overlap, so a pass over N transactions takes about N / fetchAhead round trips instead of N. */
  fetchAhead?: number;
  /** page through the whole listing (up to maxPages) instead of stopping at the first page that holds a `skip`ped signature. Needed when an earlier pass was cut short: its newest-first work would otherwise hide the older, unseen signatures. */
  pageToEnd?: boolean;
  /** if the listing was cut short by maxPages, process NOTHING and return truncated: a cut-short pass would record only the newest window and leave the older gap hidden under it. The caller then runs a pageToEnd pass. */
  abortIfTruncated?: boolean;
  /** a signature that failed on chain (nothing to decode): the caller can remember it so it is not listed again */
  onFailedOnChain?: (signature: string, slot: number) => void;
  /**
   * rewrite-v1: a slot the listing of the Dex should not be behind (a slot the caller has read an account at). The listing is asked with it; a provider that cannot serve it is asked again without,
   * and the listing then proves nothing beyond its own newest transaction.
   */
  dexMinSlot?: number;
  /** rewrite-v1: the slot up to which the Dex was listed before: its listing is paged back to there. A signature that is known does not end it: another source may have shown it first. */
  dexSince?: number;
  /** after the listings, before anything is fetched: every signature this pass will read (a caller that must not forget one writes it down here), and what the listing of the Dex shows */
  onListed?: (fresh: { signature: string; slot: number }[], dex: DexListing | null) => void;
  /** called for every decoded transaction (the CLI prints from here) */
  onDecoded?: (d: LeanDecoded, info: { signature: string; slot: number }) => void;
}

/** what one listing of the Dex proves */
export interface DexListing {
  /** everything that names the Dex up to this slot is in the listing; null = it is empty */
  to: number | null;
  /** the slot of its oldest transaction */
  from: number | null;
  /** newest first. When one of them was known before, nothing is missing in between. */
  signatures: string[];
}

export interface IngestReport {
  /** signatures fetched, oldest first */
  signatures: string[];
  /** true when a source still had unseen signatures beyond `maxPages` pages (the pass did not reach what was ingested before) */
  truncated: boolean;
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
  fetchErrors: Array<{ signature: string; error: string }>;
  trades: number;
  markets: number;
  events: number;
  lpVaultEvents: number;
  marketStatus: number;
  unresolved: Array<{ signature: string; op: string; reason: string; rowWritten: boolean }>;
  written: RecordLeanResult[];
}

const accountsOf = (r: ParsedTxResponseLike): Set<string | null> => new Set([...r.transaction.message.accountKeys, ...(r.meta?.loadedAddresses?.writable ?? []), ...(r.meta?.loadedAddresses?.readonly ?? [])].map(keyString));
/** the answer shows all of the transaction: its inner instructions, and the accounts it was listed for. Anything less is no answer: what it lacks would look like nothing had happened. */
export const isWhole = (r: ParsedTxResponseLike, listedFor: readonly string[]): boolean => { if (!r.meta?.innerInstructions) return false; const named = accountsOf(r); return listedFor.every((a) => named.has(a)); };
const noState: StateReader = () => undefined;
const calls = (t: LeanTx) => t.instructions.flatMap((i) => [i, ...i.inner]);
/** how many transactions of a market back a StartWindDown is looked for when a clear is not known to follow one */
const WIND_DOWN_LOOKBACK = 100;

/** One pass over the configured programs. Idempotent: every writer dedupes on its own key, so re-running a window changes nothing. */
export async function ingestLean(opts: IngestOptions): Promise<IngestReport> {
  const { rpc, programs } = opts;
  const { readMarket } = readersOf(programs.coreRules);
  const limit = Math.min(Math.max(opts.limit ?? 100, 1), 1000);
  const commitment = opts.commitment ?? "confirmed";
  const bySig = new Map<string, { slot: number; err: unknown }>();
  let truncated = false;
  const sources = [...new Set(opts.sourceAddresses ?? leanProgramIds(programs))];
  // rewrite-v1: every trade and takeover names the Dex, so the Dex's listing says which come before a transaction. The other sources are separate requests, perhaps to a node that is further on:
  // the Dex is asked last, and what its listing does not hold yet waits (below)
  const dex = programs.coreRules && programs.dex && sources.includes(programs.dex) ? programs.dex : null, ordering = dex !== null || !programs.coreRules || !programs.dex || sources.some((s) => programs.core.has(s));
  const lists = new Map<string, Array<{ signature: string; slot: number; err: unknown }>>();
  let dexServed = -1; // the Dex's listing came from a node that is not behind this slot
  for (const program of dex ? [...sources.filter((s) => s !== dex), dex] : sources) {
    let before: string | undefined;
    const all: Array<{ signature: string; slot: number; err: unknown }> = [];
    lists.set(program, all);
    for (let page = 0; page < (opts.maxPages ?? 10); page++) {
      const cfg: Record<string, unknown> = { limit, commitment };
      if (before) { cfg.before = before; if (programs.coreRules) cfg.minContextSlot = all[0].slot; } // a node that does not know `before` yet answers with an empty page, which would look like the start of the history
      if (opts.since) cfg.until = opts.since;
      let list: Array<{ signature: string; slot: number; err: unknown }> | null = null;
      const least = Math.max(opts.dexMinSlot ?? 0, ...[...lists.values()].map((l) => l[0]?.slot ?? 0)); // not behind what the other sources have just shown either
      if (page === 0 && program === dex && opts.dexMinSlot !== undefined && least > 0) {
        try { list = await rpc("getSignaturesForAddress", [program, { ...cfg, minContextSlot: least }]); dexServed = least; } catch { /* behind, or the provider does not know the option: without it */ }
      }
      list ??= (await rpc("getSignaturesForAddress", [program, cfg])) as Array<{ signature: string; slot: number; err: unknown }>;
      all.push(...list);
      if (list.length < limit) break;
      const since = program === dex ? opts.dexSince ?? -1 : -1;
      if (!opts.pageToEnd && (since >= 0 ? list[list.length - 1].slot < since : opts.skip && list.some((s) => opts.skip!(s.signature)))) break; // reached what an earlier pass ingested
      if (page === (opts.maxPages ?? 10) - 1) truncated = true;
      before = list[list.length - 1].signature;
    }
  }
  for (const program of sources) for (const s of lists.get(program)!) bySig.set(s.signature, { slot: s.slot, err: s.err }); // in the order of the sources, whatever the order of the requests
  const dexListed = new Set(dex ? lists.get(dex)!.map((s) => s.signature) : []), dexTo = dex ? lists.get(dex)![0]?.slot ?? -1 : -1;
  // oldest first: a market is created before it is activated, a fill follows its market
  // (getSignaturesForAddress lists newest first, also inside one slot: reverse before the stable sort by slot, so transactions of the same slot stay in execution order)
  if (truncated && opts.abortIfTruncated) return { signatures: [], truncated: true, newest: null, failedOnChain: 0, foreignDexTxs: 0, ownerUnknownTxs: 0, provenForeignTxs: 0, ownerUnknown: [], fetchErrors: [], trades: 0, markets: 0, events: 0, lpVaultEvents: 0, marketStatus: 0, unresolved: [], written: [] };
  const ordered = [...bySig.entries()].reverse().sort((a, b) => a[1].slot - b[1].slot);
  const report: IngestReport = { signatures: [], truncated: false, newest: null, failedOnChain: 0, foreignDexTxs: 0, ownerUnknownTxs: 0, provenForeignTxs: 0, ownerUnknown: [], fetchErrors: [], trades: 0, markets: 0, events: 0, lpVaultEvents: 0, marketStatus: 0, unresolved: [], written: [] };
  if (opts.onListed) {
    const d = dex ? lists.get(dex)! : null;
    opts.onListed(ordered.filter(([s]) => !opts.skip?.(s)).map(([signature, i]) => ({ signature, slot: i.slot })),
      d && { to: d.length ? Math.max(d[0].slot, dexServed) : null, from: d.length ? d[d.length - 1].slot : null, signatures: d.map((s) => s.signature) });
  }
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
      if (!r || (programs.coreRules && !isWhole(r, [market]))) return;
      const t = leanTxFromParsed(s.signature, r);
      if (!t.instructions.some((i) => programs.core.has(i.programId) && i.data[0] === CORE_OP.StartWindDown && i.accounts[0] === market)) continue;
      const { recordLeanTransaction } = await import("../services/leanRecorder.js");
      // the market is proven the stack's: the clear that named it was in scope (Core checked its dex), and its head state is passed so the decoder can read the dex field
      const own = opts.deps!.positionContext!;
      const deps = { ...opts.deps!, positionContext: { ...own, ownsAccount: (k: string) => k === market || own.ownsAccount?.(k) === true } };
      const rec = await recordLeanTransaction(t, programs, (k) => (k === market ? headStates(k) : undefined), deps);
      accumulate(report, rec.decoded);
      opts.onDecoded?.(rec.decoded, { signature: s.signature, slot: t.slot });
      return;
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
    if (ahead > 1) for (let j = at; j < ordered.length && j < at + ahead; j++) if (!ordered[j][1].err && !opts.skip?.(ordered[j][0])) startFetch(ordered[j][0]); // only the fetches run ahead: the loop body below still records one transaction at a time, oldest first
    if (opts.skip?.(signature)) continue;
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
      report.fetchErrors.push({ signature, error: e instanceof Error ? e.message : String(e) });
      if (opts.stopOnFetchError) break;
      continue;
    }
    resp = got.resp;
    if (!resp) {
      report.fetchErrors.push({ signature, error: "getTransaction returned null (not yet available or pruned)" });
      if (opts.stopOnFetchError) break;
      continue;
    }
    // half an answer is no answer: without the inner instructions a trade made by another program does not show, and a transaction the Dex's listing names has the Dex among its accounts
    if (programs.coreRules && !isWhole(resp, dexListed.has(signature) ? [dex!] : [])) {
      report.fetchErrors.push({ signature, error: "getTransaction answered without the inner instructions or the accounts of the transaction" });
      if (opts.stopOnFetchError) break;
      continue;
    }
    const tx = leanTxFromParsed(signature, resp);
    if (dex && !dexListed.has(signature) && tx.slot >= dexTo && calls(tx).some((i) => programs.core.has(i.programId) && i.accounts.includes(dex))) {
      report.fetchErrors.push({ signature, error: "the listing of the Dex does not show this transaction yet: older ones may be missing" });
      if (opts.stopOnFetchError) break;
      continue;
    }
    // a look at one add-on program only (the Launcher poll): a trade in it may have older ones before it that only the Dex lists, so the next pass over the Dex records it
    if (!ordering && calls(tx).some((i) => programs.core.has(i.programId) && POSITION_CHANGING_OPS.has(i.data[0]))) continue;
    let states: StateReader = noState;
    if (opts.headState !== false) {
      const first = decodeLeanTransaction(tx, programs, noState, opts.deps?.positionContext);
      // a ClearDeadLeg not known to follow a StartWindDown: that StartWindDown may have been sent as its own transaction, which touches only the market and is never listed
      const clears = first.events.filter((e) => e.kind === "dead_leg_cleared" && (e.detail as { wind_down?: boolean }).wind_down === false).map((e) => e.slab_address).filter((x): x is string => !!x);
      const need = [...new Set([...first.trades.filter((t) => !t.is_liquidation && t.fee === 0).map((t) => t.slab_address), ...clears])];
      if (need.length) states = await headStates(rpc, need, commitment);
      const matchers = first.unresolved.map((u) => u.matcher).filter((x): x is NonNullable<typeof x> => !!x);
      if (matchers.length) states = overlay(states, await matcherPostStates(rpc, programs, matchers, { signature, slot: tx.slot }, commitment, opts.matcherSeen));
      if (opts.extraStates && first.unresolved.some((u) => u.op === "Liquidate" || u.op === "Takeover" || u.matcher)) states = overlay(states, await opts.extraStates(tx, first));
      if (!opts.dry && opts.deps) {
        for (const m of new Set(clears)) {
          const view = readMarket(states(m)?.post);
          if (!view || view.status === 0) continue; // still active now: it was active at the clear
          await recordEarlierWindDown(m, signature, tx.slot, states);
        }
      }
    }
    if (opts.dry || !opts.deps) {
      const d = decodeLeanTransaction(tx, programs, states);
      accumulate(report, d);
      opts.onDecoded?.(d, { signature, slot: tx.slot });
    } else {
      const { recordLeanTransaction } = await import("../services/leanRecorder.js");
      const record = async () => {
        const r = await recordLeanTransaction(tx, programs, states, opts.deps!);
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

/** how many of the latest transactions of a matcher account, and of its owner, are searched */
const OWNER_LOOKBACK = 100;
/**
 * rewrite-v1 matcher trades: the executed price and size exist only in the matcher's account. The next trade overwrites them, and so may anybody: a quote needs no signer and carries any number the
 * caller likes, so neither the number nor the quotes in some later bytes say whose answer they are (PropAmm.lean, Op 2). Two proofs:
 *   1. bytes of the account as of a slot S not before the trade, and no other transaction that names the account from the trade's slot up to S: they are what the trade left.
 *      They come from the read below or from what the caller saw earlier (`seen`);
 *   2. the matcher is the configured PropAMM and its settings did not change since: every change is signed by the account's owner, so the owner's
 *      transactions from this slot on are read and none may call the matcher with anything but a quote. The answer is then recomputed.
 * The account is read FIRST, by a node that has seen the trade; the listings come second and from a node that is not behind that read (`minContextSlot`), so what happened in between shows up.
 * Neither holds = no state = no row (`unresolved`).
 */
async function matcherPostStates(rpc: RpcCall, programs: LeanPrograms, asks: NonNullable<LeanDecoded["unresolved"][number]["matcher"]>[], at: { signature: string; slot: number }, commitment: string, seen?: IngestOptions["matcherSeen"]): Promise<StateReader> {
  const ctxs = [...new Set(asks.map((a) => a.ctx))];
  const res = (await rpc("getMultipleAccounts", [ctxs, { encoding: "base64", commitment, minContextSlot: at.slot }])) as { context?: { slot?: number }; value: Array<{ data: [string, string] } | null> };
  const readAt = Number(res.context?.slot ?? 0), proven = new Map<string, Uint8Array>();
  for (const a of asks) {
    const acc = readAt >= at.slot ? res.value[ctxs.indexOf(a.ctx)] : null, now = acc ? new Uint8Array(Buffer.from(acc.data[0], "base64")) : null;
    const states = [seen?.(a.ctx, at.slot, u64(a.request, RwReqOff.number)) ?? null, now && { slot: readAt, data: now }].filter((x) => x !== null);
    if (!states.length) continue;
    const list = (await rpc("getSignaturesForAddress", [a.ctx, { limit: OWNER_LOOKBACK, commitment, minContextSlot: Math.max(...states.map((s) => s.slot)) }])) as Array<{ signature: string; slot: number; err: unknown }>;
    const whole = list.some((s) => s.signature === at.signature) && (list.length < OWNER_LOOKBACK || list[list.length - 1].slot < at.slot);
    const left = whole ? states.find((x) => !list.some((s) => !s.err && s.signature !== at.signature && s.slot >= at.slot && s.slot <= x.slot)) : undefined;
    if (left) proven.set(a.ctx, left.data);
    else if (now && programs.propAmm?.has(a.program) && now.length === PROP_AMM_CTX_SIZE && (await settingsUnchanged(rpc, a, keyAt(now, PropAmmOff.owner), at, commitment, readAt))) {
      const answer = propAmmAnswer(now, a.request);
      if (answer) proven.set(a.ctx, answer);
    }
  }
  return (k) => (proven.has(k) ? { post: proven.get(k) } : undefined);
}
async function settingsUnchanged(rpc: RpcCall, a: { ctx: string; program: string }, owner: string, at: { signature: string; slot: number }, commitment: string, minContextSlot: number): Promise<boolean> {
  const list = (await rpc("getSignaturesForAddress", [owner, { limit: OWNER_LOOKBACK, commitment, minContextSlot }])) as Array<{ signature: string; slot: number; err: unknown }>;
  if (list.length === OWNER_LOOKBACK && list[list.length - 1].slot >= at.slot) return false; // the listing does not reach back to the trade
  for (const s of list) {
    if (s.err || s.slot < at.slot || s.signature === at.signature) continue;
    const r = (await rpc("getTransaction", [s.signature, { encoding: "jsonParsed", maxSupportedTransactionVersion: 1, commitment }])) as ParsedTxResponseLike | null;
    if (!r || !isWhole(r, [owner])) return false;
    if (calls(leanTxFromParsed(s.signature, r)).some((x) => x.programId === a.program && x.accounts[0] === a.ctx && x.data[0] !== PROP_AMM_QUOTE)) return false;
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
