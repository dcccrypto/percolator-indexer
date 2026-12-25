/**
 * The indexing loop of the service (service.ts) and, for rewrite-v1, its live side: new markets within seconds, price samples, and the states a
 * liquidation needs. Older rules run the plain loop (one full pass every `pollMs`) as before.
 *
 * rewrite-v1 keeps the RPC budget small:
 *   - websocket up (logsSubscribe on the Launcher and the Dex, ONE programSubscribe for every market of the stack (or accountSubscribe per market, oracle config and price source
 *     when LEAN_WS_STREAM=accounts), slotSubscribe as heartbeat): pushes cost no request; a full pass every LEAN_SAFETY_PASS_MS (60 s) and one read of the accounts every
 *     LEAN_SAMPLE_MS (30 s) catch up whatever a push did not bring. With a keyed endpoint 120 s and 60 s are enough and cost half of the idle requests.
 *   - websocket down or silent: the Launcher's signatures every 2 s, a full pass every `pollMs`, the accounts every 10 s.
 *   - every (re)connect runs a full pass and a sample at once.
 */
import { PublicKey } from "@solana/web3.js";
import { ingestLean, type IngestReport, type RpcCall } from "./ingest.js";
import { LocalLeanStore } from "./local-store.js";
import { MarketData, type Account } from "./marketData.js";
import { MAGIC, POSITION_CHANGING_OPS, PflOff, RW_CORE_OP, RW_PORTFOLIO_SIZE, RwLegOff, RwMktOff, RwPflOff, SIDE, readRwMarket, readRwPortfolio, u64 } from "./layout.js";
import { red } from "./rpc-util.js";
import { leanTxFromParsed } from "./tx.js";
import type { LeanDecoded, LeanPrograms, LeanTx, StateReader } from "./types.js";

export interface SocketLike {
  send(data: string): void;
  close(): void;
  onopen: ((e?: unknown) => void) | null;
  onclose: ((e?: unknown) => void) | null;
  onerror: ((e?: unknown) => void) | null;
  onmessage: ((e: { data: unknown }) => void) | null;
}

const SILENT_MS = 10_000, COMMITMENT = "confirmed";
/** events after which the portfolios they name hold something else */
const MOVES: ReadonlySet<string> = new Set(["fill", "liquidation", "dead_leg_cleared", "rc_split", "rc_drain"]);

/** one programSubscribe: every account of `program` that passes the filters (dataSize / memcmp), pushed when it changes */
export interface ProgramWatch { program: string; filters: ({ dataSize: number } | { memcmp: { offset: number; bytes: string } })[] }

/** One websocket with its subscriptions; reconnects by itself and says whether it is worth trusting. */
export class LiveSocket {
  private ws: SocketLike | null = null;
  private open = false;
  private lastMessage = 0;
  private nextTry = 0;
  private backoff = 1000;
  private id = 0;
  private readonly asked = new Map<number, { kind: "logs" | "account" | "program"; key: string }>();
  private readonly subs = new Map<number, { kind: "logs" | "account" | "program"; key: string }>();
  private readonly accounts = new Set<string>();
  reconnects = 0;

  constructor(private readonly make: () => SocketLike, private readonly logs: readonly string[], private readonly on: {
    open: () => void; signature: (source: string, signature: string) => void; account: (key: string, account: Account | null, slot: number, viaProgram: boolean) => void; refused?: (what: string) => void;
  }, private readonly now: () => number = Date.now, private readonly programs: readonly ProgramWatch[] = []) {}

  healthy(): boolean { return this.open && this.now() - this.lastMessage < SILENT_MS; }

  /** connect when due, drop a silent socket */
  tick(): void {
    const now = this.now();
    if (this.ws && now - this.lastMessage >= SILENT_MS) this.drop();
    if (this.ws || now < this.nextTry) return;
    try {
      const ws = this.make();
      this.ws = ws; this.lastMessage = now;
      ws.onopen = () => {
        this.open = true; this.backoff = 1000; this.lastMessage = this.now(); this.reconnects++;
        this.send("slotSubscribe", []);
        for (const k of this.logs) this.subscribe("logs", k);
        for (const [i, p] of this.programs.entries()) this.subscribe("program", String(i), p);
        for (const k of this.accounts) this.subscribe("account", k);
        this.on.open();
      };
      ws.onclose = ws.onerror = () => { if (this.ws === ws) this.drop(); };
      ws.onmessage = (e) => { if (this.ws === ws) this.message(String(e.data)); };
    } catch { this.drop(); }
  }
  private drop(): void {
    const ws = this.ws;
    this.ws = null; this.open = false; this.asked.clear(); this.subs.clear();
    this.nextTry = this.now() + this.backoff;
    this.backoff = Math.min(30_000, this.backoff * 2);
    try { ws?.close(); } catch { /* already closed */ }
  }
  close(): void { this.nextTry = Number.MAX_SAFE_INTEGER; this.drop(); this.nextTry = Number.MAX_SAFE_INTEGER; }

  watch(keys: readonly string[]): void {
    for (const k of keys) if (!this.accounts.has(k)) { this.accounts.add(k); if (this.open) this.subscribe("account", k); }
  }
  private send(method: string, params: unknown[]): void {
    try { this.ws?.send(JSON.stringify({ jsonrpc: "2.0", id: ++this.id, method, params })); } catch { this.drop(); }
  }
  private subscribe(kind: "logs" | "account" | "program", key: string, program?: ProgramWatch): void {
    this.asked.set(this.id + 1, { kind, key }); // before the send: the answer names this id
    if (kind === "logs") this.send("logsSubscribe", [{ mentions: [key] }, { commitment: COMMITMENT }]);
    else if (kind === "program" && program) this.send("programSubscribe", [program.program, { encoding: "base64", commitment: COMMITMENT, filters: program.filters }]);
    else this.send("accountSubscribe", [key, { encoding: "base64", commitment: COMMITMENT }]);
  }
  private message(text: string): void {
    this.lastMessage = this.now();
    let m: any;
    try { m = JSON.parse(text); } catch { return; }
    if (typeof m.id === "number") {
      const what = this.asked.get(m.id);
      if (what && typeof m.result === "number") this.subs.set(m.result, what);
      else if (what?.kind === "program" && m.error) this.on.refused?.(String(m.error?.message ?? "refused").slice(0, 120)); // the provider does not serve programSubscribe: the caller falls back to one subscription per account
      return;
    }
    const sub = this.subs.get(m.params?.subscription), result = m.params?.result;
    if (!sub || !result) return;
    if (m.method === "logsNotification" && sub.kind === "logs" && typeof result.value?.signature === "string" && !result.value.err) this.on.signature(sub.key, result.value.signature);
    if (m.method === "accountNotification" && sub.kind === "account") this.on.account(sub.key, accountOf(result.value), Number(result.context?.slot ?? 0), false);
    // ONE subscription for every account of a program that matches the filters (all the markets of the stack), whatever their number: the public endpoint allows 250 per connection
    if (m.method === "programNotification" && sub.kind === "program" && typeof result.value?.pubkey === "string") this.on.account(result.value.pubkey, accountOf(result.value.account), Number(result.context?.slot ?? 0), true);
  }
}

/** LEAN_WS_URL, or the RPC url as a websocket url (an explicit port moves up by one, as web3.js does); null = none */
export function websocketUrl(rpc: string, configured: string | undefined): string | null {
  const c = configured?.trim();
  if (c) return c === "off" ? null : c;
  const u = new URL(rpc);
  u.protocol = u.protocol === "https:" ? "wss:" : "ws:";
  if (u.port) u.port = String(Number(u.port) + 1);
  return u.toString();
}

const accountOf = (v: any): Account | null => (v && Array.isArray(v.data) ? { data: new Uint8Array(Buffer.from(v.data[0], "base64")), owner: String(v.owner) } : null);

export interface IndexerOptions {
  store: LocalLeanStore;
  rpc: RpcCall;
  programs: LeanPrograms;
  sources: string[];
  pollMs: number;
  /** rewrite-v1: present = keep market data */
  market?: { data: MarketData; launcher?: string; dex: string; socket?: () => SocketLike;
    /** push the markets with ONE programSubscribe on Core (filtered to this dex) instead of one accountSubscribe per market, oracle config and price source: the subscriptions then stay at 4 for any number of markets */
    stream?: ProgramWatch };
  env?: Readonly<Record<string, string | undefined>>;
  log?: (line: string) => void;
  now?: () => number;
}

export class Indexer {
  lastPass = 0;
  lastSlot = 0;
  passes = 0;
  lastErr = "";
  /** signatures listed that were already known (a catch-up over a restored database reads many and decodes none: that is progress too) */
  scanned = 0;
  /** a transaction cannot be fetched at the moment (until it is read or given up on) */
  get failing(): boolean { return this.failures.size > 0; }
  behind: boolean;
  private rereadPending: boolean;
  private lastFull = 0;
  /** a full pass this often while the socket is up, and an account sample this often (LEAN_SAFETY_PASS_MS, LEAN_SAMPLE_MS) */
  private safetyMs = 60_000; private sampleMs = 30_000;
  /** the history counts as read up to now while the last pass is younger than this: longer than the safety pass, never under 5 minutes */
  get staleMs(): number { return Math.max(300_000, Math.round(this.safetyMs * 2.5)); }
  private lastAny = 0;
  private lastPeek = 0;
  private lastSample = 0;
  private sampleNow = true;
  private readonly failures = new Map<string, { n: number; since: number }>();
  /** pushed signatures not yet recorded */
  private readonly pending = new Map<string, { source: string; at: number; next: number; tries: number }>();
  /** recorded by the Launcher poll, not yet by a pass (which alone marks `seen`, so no older signature is ever hidden) */
  private readonly peeked = new Set<string>();
  /** portfolios whose positions changed: their snapshot is read after the pass */
  private readonly dirty = new Set<string>();
  /** the markets of those changes: read in the same request, so the position and "the market is active" are facts of one slot */
  private readonly dirtyMarkets = new Set<string>();
  /** the slot of the last known move of each of those accounts: a node that is behind it shows the state BEFORE the move, which must not be kept as the state now */
  private readonly movedAt = new Map<string, number>();
  private lastDirty = 0;
  private readonly calls: number[] = [];
  readonly rpc: RpcCall;
  readonly socket: LiveSocket | null = null;
  private streamed: boolean;
  /**
   * How soon a pushed signature is read: at most one listing pass per `launcher` / `dex` ms after the last one, the next look at a signature the listing did not show yet after `retry` ms (then doubling).
   * Defaults suit the free endpoint (1.9 requests/s shared: a pass is 1 listing + 1 transaction request). LEAN_FAST=1 (a keyed endpoint) reads a push at the next 250 ms tick: the row is in the database one
   * listing round trip plus one transaction round trip after the push. Single values: LEAN_PUSH_GATE_LAUNCHER_MS, LEAN_PUSH_GATE_MS, LEAN_PUSH_RETRY_MS.
   */
  private readonly gate: { launcher: number; dex: number; retry: number };
  private readonly now: () => number;
  private readonly log: (l: string) => void;
  private readonly env: Readonly<Record<string, string | undefined>>;

  constructor(private readonly o: IndexerOptions) {
    this.now = o.now ?? Date.now;
    this.log = o.log ?? (() => {});
    this.env = o.env ?? {};
    this.rpc = (method, params) => { this.calls.push(this.now()); if (this.calls.length > 5000) this.calls.splice(0, 1000); return o.rpc(method, params); };
    this.rereadPending = o.store.startReread(); // the transactions an older decoder read with less care are decoded again by the next full pass; it sets `catchup`, so it comes first
    this.behind = o.store.getMeta("catchup") !== null; // persisted: a restart in the middle of a catch-up must resume it
    const m = o.market;
    this.streamed = !!m?.stream;
    const fast = this.env.LEAN_FAST === "1", num = (k: string, d: number) => { const v = Number(this.env[k]); return this.env[k] !== undefined && Number.isFinite(v) && v >= 0 ? v : d; };
    this.safetyMs = num("LEAN_SAFETY_PASS_MS", 60_000); this.sampleMs = num("LEAN_SAMPLE_MS", 30_000);
    this.gate = { launcher: num("LEAN_PUSH_GATE_LAUNCHER_MS", fast ? 250 : 1000), dex: num("LEAN_PUSH_GATE_MS", fast ? 250 : 2000), retry: num("LEAN_PUSH_RETRY_MS", fast ? 500 : 2000) };
    if (m?.socket) {
      this.socket = new LiveSocket(m.socket, [m.dex, ...(m.launcher ? [m.launcher] : [])], {
        open: () => { this.lastFull = 0; this.sampleNow = true; }, // whatever was missed while the socket was down
        refused: (why) => { if (!this.streamed) return; this.streamed = false; this.log(`programSubscribe refused (${why}): one subscription per account from now on`); this.sampleNow = true; },
        signature: (source, signature) => { if (!o.store.seen(signature)) this.pending.set(signature, { source, at: this.now(), next: 0, tries: 0 }); },
        account: (key, account, slot, viaProgram) => { if (!viaProgram || m.data.owns(key)) m.data.apply(key, account, slot); }, // a program stream also carries markets of other stacks that share the Core: only the listed ones count
      }, this.now, m.stream ? [m.stream] : []);
    }
  }

  requestsLastMinute(): number { const cut = this.now() - 60_000; return this.calls.filter((t) => t > cut).length; }
  /** the history is read up to now: volumes and trade counts are whole */
  complete(): boolean {
    const skipped = this.o.store.getMeta("lastSkip");
    return this.o.store.getMeta("backfilled") !== null && !this.behind && this.now() - this.lastPass < this.staleMs && (skipped === null || this.now() - Number(skipped) > 86_400_000);
  }

  /** one ingest pass over `sources`; `peek` = do not mark signatures as seen */
  async pass(sources: string[] = this.o.sources, peek = false): Promise<IngestReport | null> {
    const { store, programs, market } = this.o;
    const whole = sources.length === this.o.sources.length && !peek;
    this.lastAny = this.now();
    try {
      const first = store.getMeta("backfilled") === null, full = !peek && (first || this.behind); // behind: the last pass was cut short, so older unseen signatures may sit under seen ones
      let found = 0;
      // oldest first; the pass STOPS at the first transaction it cannot fetch (nothing newer is recorded ahead of it) and retries it next pass
      const r = await ingestLean({ rpc: this.rpc, programs, sourceAddresses: sources, limit: full ? 1000 : peek ? 20 : 100, maxPages: full ? Number(this.env.LEAN_BACKFILL_PAGES ?? 300) : peek ? 1 : 40, pageToEnd: full, abortIfTruncated: !full && !peek, deps: store.deps(), headState: true, stopOnFetchError: true, fetchAhead: Number(this.env.LEAN_FETCH_AHEAD ?? 8),
        extraStates: market ? (tx, d) => this.extraStates(tx, d) : undefined,
        matcherSeen: market ? (ctx, from, number) => market.data.matcherSeen(ctx, from, number) : undefined,
        skip: (s) => { const known = store.seen(s) || (peek && this.peeked.has(s)); if (known) this.scanned++; return known; },
        onFailedOnChain: (sig, slot) => { if (!peek) store.markSeen(sig, slot); },
        onDecoded: (d, info) => {
          if (peek) this.peeked.add(info.signature); else { store.markSeen(info.signature, info.slot); this.peeked.delete(info.signature); this.failures.delete(info.signature); }
          if (!peek) for (const u of d.ownerUnknown) store.setMeta(`ownerunknown:${info.signature}`, `${u.program} op ${u.op} account ${u.account ?? "-"}`); // audit list: distinct from the foreign-Dex skips
          this.pending.delete(info.signature);
          this.lastSlot = Math.max(this.lastSlot, info.slot);
          if (d.markets.length) { found += d.markets.length; this.sampleNow = true; }
          if (market) this.touched(d, info.slot);
        } });
      if (market) await this.readDirty();
      if (peek) return r;
      // a cut-short steady pass recorded nothing (abortIfTruncated): the next pass is a full one. A full pass ends the catch-up only when it ran clean to the end of the listing.
      if (!full && r.truncated) { this.behind = true; store.setMeta("catchup", new Date().toISOString()); }
      if (full && r.truncated) this.log("ALARM a full pass is truncated (more than LEAN_BACKFILL_PAGES x 1000 signatures on a source): older history is not reached");
      else if (full && whole && !r.fetchErrors.length && !r.truncated) {
        store.deleteMeta("catchup");
        const e = store.endCleanFullPass(first, this.rereadPending); // see there: the first pass of a fresh DB re-arms the re-read, only a later clean full pass finishes it
        this.rereadPending = e.reread; this.behind = e.behind;
      }
      this.lastPass = this.now(); this.passes++; this.lastErr = "";
      if (r.fetchErrors.length) this.fetchFailed(r.fetchErrors[0]);
      if (r.signatures.length) this.log(`pass ${this.passes}: ${r.signatures.length} new signature(s), trades ${r.trades} markets ${r.markets} events ${r.events} unresolved ${r.unresolved.length} fetchErrors ${r.fetchErrors.length}${r.provenForeignTxs ? ` foreignDexTxs ${r.provenForeignTxs} (skipped: another Dex)` : ""}${r.ownerUnknown.length ? ` OWNER-UNKNOWN ${r.ownerUnknown.length} instruction(s) in ${r.ownerUnknownTxs} tx (skipped, not proven foreign: ${r.ownerUnknown.slice(0, 5).map((u) => `${u.signature.slice(0, 12)}…/${u.program}${u.op}`).join(" ")})` : ""}${r.truncated ? " TRUNCATED (more history than one pass reads: catching up)" : ""}`);
      return r;
    } catch (e) { this.lastErr = red(String((e as Error).message ?? e)).slice(0, 200); this.log(`pass failed: ${this.lastErr}`); return null; }
  }

  private fetchFailed(f: { signature: string; error: string }): void {
    const { store } = this.o;
    const giveUpMs = Number(this.env.LEAN_GIVE_UP_MS ?? 600_000); // gives up only after BOTH N passes AND this much wall-clock time (a catch-up pass repeats every second)
    const maxFails = Number(this.env.LEAN_MAX_FETCH_FAILS ?? 20);
    const prev = this.failures.get(f.signature), n = (prev?.n ?? 0) + 1, since = prev?.since ?? this.now();
    this.failures.set(f.signature, { n, since });
    this.lastErr = red(`cannot fetch ${f.signature.slice(0, 12)}… (${n}/${maxFails}): ${f.error.slice(0, 120)}`);
    if (n >= maxFails && this.now() - since >= giveUpMs) {
      store.markSeen(f.signature, 0); store.setMeta(`skipped:${f.signature}`, f.error.slice(0, 200)); store.setMeta("lastSkip", String(this.now())); this.failures.delete(f.signature);
      this.log(`ALARM gave up on ${f.signature} after ${n} passes: ${f.error.slice(0, 120)}`);
    }
  }

  // ------------------------------------------------------------------------------------------------ market data
  private async accounts(keys: string[], minContextSlot?: number): Promise<{ slot: number; value: (Account | null)[] }> {
    const res = (await this.rpc("getMultipleAccounts", [keys, { encoding: "base64", commitment: COMMITMENT, ...(minContextSlot !== undefined ? { minContextSlot } : {}) }])) as { context?: { slot?: number }; value: unknown[] };
    return { slot: Number(res.context?.slot ?? 0), value: res.value.map(accountOf) };
  }

  /** read every market, oracle cfg and source (one request per 100 accounts) */
  async sample(): Promise<void> {
    const data = this.o.market!.data;
    this.sampleNow = false; this.lastSample = this.now();
    try {
      const seen = new Set<string>();
      // a second round reads what the first one named (launcher record -> oracle cfg -> price source)
      for (let round = 0; round < 3; round++) {
        const keys = data.wanted().filter((k) => !seen.has(k));
        for (let i = 0; i < keys.length; i += 100) {
          const part = keys.slice(i, i + 100);
          const res = await this.accounts(part);
          res.value.forEach((a, j) => data.apply(part[j], a, res.slot));
        }
        keys.forEach((k) => seen.add(k));
        if (!keys.length) break;
      }
      // streamed: the markets come by the program subscription and oracle configs and price sources are read here; the matcher accounts are not Core accounts, so they are watched by key
      this.socket?.watch(this.streamed ? data.matcherAccounts() : data.wanted());
    } catch (e) { this.lastErr = red(String((e as Error).message ?? e)).slice(0, 200); this.log(`sample failed: ${this.lastErr}`); }
  }

  private touched(d: LeanDecoded, slot: number): void {
    const at = (k: string) => this.movedAt.set(k, Math.max(this.movedAt.get(k) ?? 0, slot));
    const market = (m: string) => { this.dirtyMarkets.add(m); at(m); }, portfolio = (p: string) => { this.dirty.add(p); at(p); this.o.market!.data.forgetSnapshot(p); };
    // a fill that could not be read moved positions all the same
    for (const u of d.unresolved) if (!u.rowWritten) { if (u.scope?.slab) market(u.scope.slab); u.scope?.portfolios.forEach(portfolio); }
    for (const e of d.events) {
      if (!MOVES.has(e.kind)) continue;
      if (e.slab_address) market(e.slab_address);
      const x = e.detail as Record<string, unknown>;
      for (const p of [e.subject, x.long_portfolio, x.short_portfolio, x.lp_portfolio, x.taker_portfolio, x.takeover_portfolio]) if (typeof p === "string") portfolio(p);
    }
  }
  /** what a node that is behind the move answered is not kept: the account stays on the list and is asked for again (tick) */
  private async readDirty(): Promise<void> {
    this.lastDirty = this.now();
    if (!this.dirty.size) { for (const m of this.dirtyMarkets) this.movedAt.delete(m); return this.dirtyMarkets.clear(); }
    const { data } = this.o.market!, markets = [...this.dirtyMarkets].filter((m) => data.owns(m)).slice(0, 50), keys = [...this.dirty].slice(0, 100 - markets.length);
    try {
      const res = await this.accounts([...keys, ...markets]);
      res.value.forEach((a, i) => {
        const k = i < keys.length ? keys[i] : markets[i - keys.length], behind = res.slot < (this.movedAt.get(k) ?? 0);
        if (i >= keys.length) data.apply(k, a, res.slot);
        else if (!behind && a && a.data.length === RW_PORTFOLIO_SIZE && res.slot > 0) data.saveSnapshot(k, res.slot, a.data);
        if (behind) return;
        (i < keys.length ? this.dirty : this.dirtyMarkets).delete(k); this.movedAt.delete(k);
      });
    } catch (e) { this.log(`portfolio read failed: ${red(String((e as Error).message ?? e)).slice(0, 120)}`); }
  }

  /** what only this process has: the positions before a liquidation */
  private async extraStates(tx: LeanTx, first: LeanDecoded): Promise<StateReader> {
    return first.unresolved.some((u) => u.op === "Liquidate") ? await this.liquidationStates(tx, first) : () => undefined;
  }

  /**
   * A Liquidate / Takeover logs nothing: its size is the position before minus the position after. Before = the snapshot read after the last
   * change of the portfolio (only if read in an earlier slot), else the sum of its recorded fills when that is provably the position. After =
   * the account now. Both are this transaction's before and after only when nothing else moved the portfolio in between: see alone().
   */
  private async liquidationStates(tx: LeanTx, first: LeanDecoded): Promise<StateReader> {
    const { data } = this.o.market!, { store, programs } = this.o;
    const victims = [...new Set(first.unresolved.filter((u) => u.op === "Liquidate").map((u) => u.scope?.portfolios[0]).filter((x): x is string => !!x))];
    const keys = [...new Set(tx.instructions.flatMap((i) => [i, ...i.inner]).filter((i) => programs.core.has(i.programId)).flatMap((i) => i.accounts))].slice(0, 100);
    const now = await this.accounts(keys, tx.slot);
    if (now.slot < tx.slot) return () => undefined; // a node that has not seen the transaction yet: its "after" would be the state before
    const states = new Map<string, { pre?: Uint8Array; post?: Uint8Array }>();
    /** the markets in which this transaction may close a position of `p`: every one an Op 12 names, the ones an Op 15 asks for */
    const closable = (p: string) => [...new Set(tx.instructions.flatMap((i) => [i, ...i.inner]).filter((i) => programs.core.has(i.programId) && i.accounts[1] === p).flatMap((i) =>
      i.data[0] === RW_CORE_OP.Liquidate ? i.accounts.slice(2) : i.data[0] === RW_CORE_OP.Takeover ? i.accounts.slice(4).filter((_, j) => i.data.length >= 9 + 8 * j && u64(i.data, 1 + 8 * j) > 0n) : []))];
    let unpriced = false; // no sample from the time of the liquidation, and too late to take the mark of now
    keys.forEach((k, i) => {
      const a = now.value[i];
      if (!a) return;
      const post = Uint8Array.from(a.data);
      const mark = data.markAt(k, tx.slot);
      if (mark === null && readRwMarket(post) && now.slot - tx.slot > 150) unpriced = true;
      if (mark !== null && post.length > RwMktOff.markPrice + 8) new DataView(post.buffer).setBigUint64(RwMktOff.markPrice, mark, true);
      states.set(k, { post });
    });
    for (const p of unpriced ? [] : victims) {
      const post = states.get(p)?.post;
      const snap = data.snapshot(p);
      let pre = snap && snap.slot < tx.slot ? snap.data : undefined;
      if (!pre) pre = this.fromFills(p, closable(p), tx) ?? undefined;
      const before = readRwPortfolio(pre), after = readRwPortfolio(post);
      if (!pre || !before || !after) { states.delete(p); continue; }
      const stored = snap !== null && pre === snap.data;
      if (!(await this.alone(p, stored ? "read" : "fills", stored ? snap.slot : -1, tx, now.slot))) { states.delete(p); continue; }
      states.set(p, { pre, post });
      store.setMeta(`liquidation:${tx.signature}`, stored ? "snapshot" : "fills");
    }
    if (unpriced) for (const p of victims) states.delete(p);
    return (k) => states.get(k);
  }

  /**
   * Nothing but `tx` moved a position of `portfolio` after slot `since` (what is known of it before) up to slot `now` (the read after it). The portfolio's own listing decides, also when the position is
   * gone: the owner may have closed the rest himself, and an Op 13 ClearDeadLeg names no dex, so the indexer's sources never list it. The listing must not be behind that read (`minContextSlot`).
   * With the recorded fills as the state before, what the store has decoded is in it. With a stored read as the state before, a decoded transaction is passed over only when it left no event of a move
   * (a refresh, a deposit): that a move is recorded does not say that the read showed it. Every other transaction is read, and none may hold a Core instruction that can change a position of the portfolio.
   */
  private async alone(portfolio: string, before: "read" | "fills", since: number, tx: LeanTx, now: number): Promise<boolean> {
    const { store, programs } = this.o, limit = 1000;
    const list = (await this.rpc("getSignaturesForAddress", [portfolio, { limit, commitment: COMMITMENT, minContextSlot: now }])) as Array<{ signature: string; slot: number; err: unknown }>;
    if (!list.some((s) => s.signature === tx.signature) || (list.length >= limit && list[list.length - 1].slot > since)) return false;
    const known = (s: string) => store.seen(s) && store.getMeta(`skipped:${s}`) === null && store.getMeta(`ownerunknown:${s}`) === null && (before === "fills" || !store.moved(s));
    const ask = list.filter((s) => !s.err && s.signature !== tx.signature && s.slot > since && (s.slot >= tx.slot || !known(s.signature)));
    if (ask.length > 10) return false;
    for (const s of ask) {
      const r = (await this.rpc("getTransaction", [s.signature, { encoding: "jsonParsed", maxSupportedTransactionVersion: 1, commitment: COMMITMENT }])) as Parameters<typeof leanTxFromParsed>[1] | null;
      if (!r) return false;
      if (leanTxFromParsed(s.signature, r).instructions.flatMap((i) => [i, ...i.inner]).some((i) => programs.core.has(i.programId) && POSITION_CHANGING_OPS.has(i.data[0]) && i.accounts.includes(portfolio))) return false;
    }
    return true;
  }

  /** a portfolio account holding what the recorded fills of `portfolio` add up to on the markets of this transaction */
  private fromFills(portfolio: string, markets: string[], tx: LeanTx): Uint8Array | null {
    const ctx = this.o.store.positionContext();
    const owner = ctx.ownerOfPortfolio(portfolio);
    if (!owner) return null;
    const b = new Uint8Array(RW_PORTFOLIO_SIZE), v = new DataView(b.buffer);
    v.setUint32(PflOff.magic, MAGIC.PORTFOLIO, true);
    b.set(new PublicKey(owner).toBytes(), RwPflOff.owner);
    let legs = 0;
    for (const m of markets) {
      const n = ctx.netPosition(portfolio, m, { slot: tx.slot, signature: tx.signature });
      if (n === null || legs >= 8) return null; // one unknown market: a leg there must not look like "no position"
      if (n === 0n) continue;
      const at = RwPflOff.headerSize + RwPflOff.legStride * legs++;
      b[at + RwLegOff.active] = 1;
      b[at + RwLegOff.side] = n > 0n ? SIDE.LONG : SIDE.SHORT;
      b.set(new PublicKey(m).toBytes(), at + RwLegOff.market);
      v.setBigUint64(at + RwLegOff.rawBasis, n > 0n ? n : -n, true);
    }
    return legs ? b : null;
  }

  // ------------------------------------------------------------------------------------------------ scheduling
  private duePushes(now: number) { return [...this.pending.values()].filter((p) => p.next <= now); }

  /** what is due now (rewrite-v1; called a few times a second, never twice at once) */
  async tick(): Promise<void> {
    const m = this.o.market!;
    this.socket?.tick();
    const up = this.socket?.healthy() ?? false;
    const now = this.now();
    for (const [sig, p] of this.pending) if (this.o.store.seen(sig) || now - p.at > 60_000) this.pending.delete(sig);
    if (this.behind || this.o.store.getMeta("backfilled") === null) {
      if (now - this.lastAny >= 1000) { this.lastFull = now; await this.pass(); }
    } else if (now - this.lastFull >= (up ? this.safetyMs : this.o.pollMs)) {
      this.lastFull = now;
      if (!(await this.pass())) this.lastFull = Math.min(now, now - this.safetyMs + this.o.pollMs); // a failed listing is tried again at the poll interval, not after a whole safety interval
    } else if (this.duePushes(now).some((p) => now - this.lastAny >= (p.source === m.launcher ? this.gate.launcher : this.gate.dex))) {
      const due = this.duePushes(now), named = new Set(due.map((p) => p.source));
      // a listing may lag behind the push: ask again, but ever more rarely
      for (const p of due) p.next = now + this.gate.retry * 2 ** p.tries++;
      // the Dex listing is always read with it: a signature is never marked seen over older unread ones of the Dex
      await this.pass(this.o.sources.filter((s) => s === m.dex || named.has(s)));
    } else if (!up && m.launcher && now - this.lastPeek >= 2000) {
      this.lastPeek = now; await this.pass([m.launcher], true);
    }
    if (this.sampleNow || this.now() - this.lastSample >= (up ? this.sampleMs : 10_000)) {
      if (m.data.wanted().length) await this.sample(); else this.sampleNow = false;
    }
    if (this.dirty.size && this.now() - this.lastDirty >= 2000) await this.readDirty(); // the node that answered was behind, or the read failed
  }
}
