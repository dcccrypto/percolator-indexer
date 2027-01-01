/**
 * The indexing loop of the service (service.ts) and, for rewrite-v1, its live side: new markets within seconds, price samples, and the price
 * of a liquidation. Older rules run the plain loop (one full pass every `pollMs`) as before.
 *
 * rewrite-v1 keeps the RPC budget small:
 *   - websocket up (logsSubscribe on the Launcher and the Dex, ONE programSubscribe for every market of the stack (or accountSubscribe per market, oracle config and price source
 *     when LEAN_WS_STREAM=accounts), slotSubscribe as heartbeat): pushes cost no request; a full pass every LEAN_SAFETY_PASS_MS (60 s) and one read of the accounts every
 *     LEAN_SAMPLE_MS (30 s) catch up whatever a push did not bring. With a keyed endpoint 120 s and 60 s are enough and cost half of the idle requests.
 *   - websocket down or silent: the Launcher's signatures every 2 s, a full pass every `pollMs`, the accounts every 10 s.
 *   - every (re)connect runs a full pass and a sample at once.
 */
import { ingestLean, ListingCut, type IngestReport, type RpcCall } from "./ingest.js";
import { LocalLeanStore } from "./local-store.js";
import { MarketData, slotMsOf, type Account } from "./marketData.js";
import { RwReqOff, u64 } from "./layout.js";
import { propAmmAnswer } from "./propAmm.js";
import { red } from "./rpc-util.js";
import type { LeanDecoded, LeanPrograms, StateReader } from "./types.js";

export interface SocketLike {
  send(data: string): void;
  close(): void;
  onopen: ((e?: unknown) => void) | null;
  onclose: ((e?: unknown) => void) | null;
  onerror: ((e?: unknown) => void) | null;
  onmessage: ((e: { data: unknown }) => void) | null;
}

/** The second look: a node may list a transaction late, when the mark is already past it. So every ten minutes a pass goes this much further back (20 minutes at 240 ms a slot; one page of 1000 for each 1000 signatures in there). */
const LOOK_MS = 600_000, LOOK_SLOTS = 5000;
/** in the place of a source: the listings of all of them taken together */
const ALL = "all sources";
/** the mark of known signatures that the node does not list and that the indexer went on from: it is a gap mark like any other (owners are not worked out), but hides no 24 h figure */
const LACKING = "skipped:listing:lacking";
/** the last good figures stand through this many whole passes that leave something waited for; a hole is marked at the next one, not before HOLE_MS (the finalized chain needs a while to show a dropped block) */
const GRACE = 2, HOLE_MS = 60_000;
const SILENT_MS = 10_000, COMMITMENT = "confirmed";
/** how often the slot time is read from the chain (one request; a failed read is asked again then), and how long the first one is waited for */
const SLOT_TIME_MS = 60_000, FIRST_SLOT_WAIT_MS = 2000;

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

const lowest = (slots: ReadonlyMap<string, number>): number => [...slots.values()].reduce((a, b) => Math.min(a, b), Infinity);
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
  /** when the last pass over every source ran clean (0 = none in this process), and how many over every source left something waited for since */
  private wholeAt = 0;
  private unclean = 0;
  /** for each lacking signature that is a hole (something at or after it is listed): the whole passes that saw it so, and since when. Which are lacking is in the file (`hole:`) */
  private readonly holes = new Map<string, { n: number; since: number }>();
  /** a full pass this often while the socket is up, and an account sample this often (LEAN_SAFETY_PASS_MS, LEAN_SAMPLE_MS) */
  private safetyMs = 60_000; private sampleMs = 30_000;
  /** the history counts as read up to now while the last pass is younger than this: longer than the safety pass, never under 5 minutes */
  get staleMs(): number { return Math.max(300_000, Math.round(this.safetyMs * 2.5)); }
  private lastAny = 0;
  private lastLook = 0;
  private deepLook = false;
  /** the most pages a catch-up has listed since a pass ended: one that fails at the same place again and again is no progress */
  private deepest = 0;
  /** sources whose listing ended too early (ListingCut) */
  private readonly cuts = new Map<string, { n: number; since: number }>();
  private lastPeek = 0;
  private lastSample = 0;
  private sampleNow = true;
  private slotAsked = -Infinity;
  private readonly failures = new Map<string, { n: number; since: number; slot: number }>();
  /** signatures with rows that no pass marked read at the slot they carry (read ahead, or to be read again): no other check looks at those rows */
  private readonly unseenRows = new Set<string>();
  /** pushed signatures not yet recorded */
  private readonly pending = new Map<string, { source: string; at: number; next: number; tries: number }>();
  /** recorded by the Launcher poll, not yet by a pass (which alone marks `seen`, so no older signature is ever hidden) */
  private readonly peeked = new Set<string>();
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
    // a catch-up begun by a version without `unread` (a way back and forth between versions): it did not say how far back it must read, so to the end
    const begun = o.store.getMeta("catchup"), unread = o.store.getMeta("unread");
    if (begun !== null ? !begun.startsWith("marks ") : o.store.getMeta("named") !== null && unread === null) o.store.setMeta("unread", "0");
    const cuts = o.store.cutListings();
    if (cuts.length) { // a listing that was taken although it was cut: tried whole again at each start; for lacking signatures alone, from a little before the oldest of them
      const lacked = cuts.every((k) => k === LACKING) ? lowest(o.store.noted("unlisted:")) : Infinity;
      o.store.setMeta("unread", String(lacked === Infinity ? 0 : Math.max(0, Math.min(lacked - LOOK_SLOTS, Number(o.store.getMeta("unread") ?? Infinity))))); o.store.catchUp();
    }
    this.lastSlot = o.store.newestSeen(); // not 0 until the first transaction of this process: a reader would take that for the whole chain behind
    const fills = o.store.rereadFastFills(); // before startReread, which drops the marks it looks for
    if (fills) this.log(`${fills} seat fill / close transaction(s) that could not be read are read again`);
    this.rereadPending = o.store.startReread(); // the transactions decoded before the wind-down close existed are decoded again by the next full pass
    this.holdUnseenRows();
    this.behind = o.store.getMeta("catchup") !== null || o.store.getMeta("named") !== null; // persisted (also by the two lines above): a restart in the middle of a catch-up must resume it
    // A file from before the mark, or a source added since: listed whole once, for what may be missing in it. Not written down: the missing mark says it at the next start, too, and a version without marks can take the file back as it was.
    if (o.store.getMeta("backfilled") !== null && o.sources.some((s) => this.listedTo(s) === null)) this.behind = true;
    const m = o.market;
    const slotMs = Number(o.store.getMeta("slotMs")); // the last measured one, so a restart while the chain does not answer is not back at the nominal value
    if (m && slotMs > 0) m.data.slotMs = slotMs;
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
  /** the last clean pass over every source is younger than `limit`, no catch-up runs, and nothing (a fetch, a doubted listing) has been waited for through more than GRACE whole passes */
  upToDate(limit: number): boolean { return this.wholeAt > 0 && this.now() - this.wholeAt < limit && !this.behind && this.unclean <= GRACE; }
  /** the history is read up to now: volumes and trade counts are whole */
  complete(): boolean {
    const skipped = this.o.store.getMeta("lastSkip");
    return this.o.store.getMeta("backfilled") !== null && this.upToDate(this.staleMs) && (skipped === null || this.now() - Number(skipped) > 86_400_000);
  }

  /** a peek reads transactions ahead of older ones, so the record says nothing about a position there, nor about who owns a portfolio by then */
  private get ahead() {
    const d = this.o.store.deps();
    return { ...d, positionContext: { ...d.positionContext!, netPosition: () => null, ownerOfPortfolio: () => null }, forgetCloses: (sig: string, now: Parameters<NonNullable<typeof d.forgetCloses>>[1]) => d.forgetCloses!(sig, now, true) };
  }
  /** The slot up to which `source` was read whole, by a pass that listed this source; null = none did. That a signature is known says nothing here: another source's pass may have read it. */
  private listedTo(source: string): number | null { const s = this.o.store.getMeta(`listed:${source}`); return s === null ? null : Number(s); }
  /** one ingest pass over `sources`; `peek` = do not mark signatures as seen. `above`: a peek after a doubted listing, of the newest 100 of each source, none older than that slot */
  async pass(sources: string[] = this.o.sources, peek = false, above?: number): Promise<IngestReport | null> {
    const { store, programs, market } = this.o;
    const whole = sources.length === this.o.sources.length && !peek;
    this.lastAny = this.now();
    try {
      const first = store.getMeta("backfilled") === null, full = !peek && (first || this.behind); // behind: the last pass was cut short, so older unseen signatures may sit under seen ones
      const look = whole && (this.deepLook || (!full && this.now() - this.lastLook >= LOOK_MS)), unread = Number(store.getMeta("unread") ?? Infinity);
      const end = full && whole; // it ends a catch-up: nothing under it is looked for again
      const bottom = end && sources.some((s) => this.listedTo(s) === null); // one of them is listed whole: so are all, or what is known could not be looked for in the listings (onListed)
      const doubt = whole ? lowest(store.noted("hole:")) : Infinity; // a doubted one is looked for however far back it lies by now
      const to = (source: string): number | null => { const t = this.listedTo(source); return bottom || t === null ? null : Math.min(look ? t - LOOK_SLOTS : t, unread, doubt); };
      const fromStart = end && sources.every((s) => (to(s) ?? 0) <= 0); // taken now: the marks move with this pass
      let pages = 0;
      let found = 0;
      let droppedHighSlot = -1;
      let listing = null as ReadonlyMap<string, unknown> | null; // what a whole pass was shown
      const held = store.skipped(); // gap marks before this pass
      // oldest first; the pass STOPS at the first transaction it cannot fetch (nothing newer is recorded ahead of it) and retries it next pass
      const r = await ingestLean({ rpc: this.rpc, programs, sourceAddresses: sources, limit: full || look ? 1000 : peek && above === undefined ? 20 : 100, maxPages: full ? Number(this.env.LEAN_BACKFILL_PAGES ?? 3000) : peek ? 1 : 40, abortIfTruncated: !full && !peek, deps: peek ? this.ahead : store.deps(), headState: true, stopOnFetchError: above === undefined, fetchAhead: Number(this.env.LEAN_FETCH_AHEAD ?? 8), // a read ahead after a doubted listing marks nothing: one that is not answered holds nothing back
        extraStates: market ? (_tx, d) => this.extraStates(d) : undefined,
        reached: to,
        shown: (source) => (peek || this.givenUp(source) ? null : this.listedTo(source)),
        onListed: async (signatures, { covered, minSlot, maxSlot }) => { // `shown` knows only how far a source once went; what is known below that must be in the listings, too, or one of them was cut (or a confirmed block was dropped)
          if (!whole) return;
          listing = signatures;
          for (const [sig, info] of signatures) {
            const prevSlot = store.seenSlot(sig);
            if (prevSlot !== null && prevSlot > 0 && prevSlot !== info.slot && (await this.notInChain(sig, prevSlot))) { // one listing that names another slot is no proof either
              store.dropTransaction(sig);
              market?.data.dropSlot(prevSlot);
              this.log(`dropped block: re-indexing ${sig} (slot ${prevSlot} -> ${info.slot})`);
            }
          }
          await this.checkUnseenRows(signatures);
          const floor = end ? Math.max(...sources.map((s) => to(s) ?? 0)) : covered;
          const marked = store.noted("unlisted:"), doubted = store.noted("hole:");
          if (look) for (const [signature, slot] of [...marked].filter(([s]) => !signatures.has(s)).sort((a, b) => b[1] - a[1]).slice(0, 64)) // marked before the chain showed it dropped: asked again with each second look
            if (await this.gone(signature, slot)) { store.dropTransaction(signature); market?.data.dropSlot(slot); droppedHighSlot = Math.max(droppedHighSlot, slot); this.log(`dropped block: purged ${signature} at slot ${slot}`); }
          const lacking = new Map(store.unlistedRows(signatures, floor).filter((m) => !marked.has(m.signature)).map((m) => [m.signature, m.slot]));
          for (const [sig, slot] of doubted) if (!signatures.has(sig)) lacking.set(sig, slot);
          const missing = [...lacking].map(([signature, slot]) => ({ signature, slot }));
          if (!missing.length) { this.cuts.delete(ALL); return; } // nothing known is lacking: short listings between good ones do not add up
          const givenUp = [...sources, ALL].some((s) => this.givenUp(s));
          const purge = (m: { signature: string; slot: number }): void => {
            store.dropTransaction(m.signature);
            market?.data.dropSlot(m.slot);
            droppedHighSlot = Math.max(droppedHighSlot, m.slot);
            this.holes.delete(m.signature);
            this.log(`dropped block: purged ${m.signature} at slot ${m.slot}`);
          };
          // Only probe as dropped-block candidates when bounded and not a pruned tail (bracketed by older listed slots, or inside the recent fork window)
          const canBeDropped = missing.length <= 64 && missing.every((m) => minSlot < m.slot || (maxSlot > 0 && maxSlot - m.slot <= 512));
          if (!canBeDropped && !end && !missing.some((m) => minSlot < m.slot || doubted.has(m.signature))) { this.cuts.delete(ALL); return; } // all older than everything listed: a node that keeps less history
          if (canBeDropped) {
            let gone = true;
            for (const m of missing) if (!(await this.gone(m.signature, m.slot))) { gone = false; break; } // nothing is deleted until the chain shows it for each
            if (gone) { missing.forEach(purge); this.cuts.delete(ALL); return; }
          }
          // Kept, and on record from now on, so that newer signatures do not push it out of sight. One with something listed at or after it is a hole: after the grace it is marked and gone on from
          let rest = 0, noted = 0;
          for (const m of missing) {
            if (!doubted.has(m.signature)) store.setMeta(`hole:${m.signature}`, String(m.slot));
            // ends early, as far as can be told: a node that is behind. More than 64 in a catch-up: a broken page rather than signatures that are lacked for good. Both wait out the whole patience
            if (m.slot > maxSlot || (end && missing.length > 64)) { rest++; continue; } // its count as a hole stays: listings of two nodes may take turns
            const h = this.holes.get(m.signature), n = (h?.n ?? 0) + 1, since = h?.since ?? this.now();
            this.holes.set(m.signature, { n, since });
            if (n <= GRACE || this.now() - since < Math.min(HOLE_MS, this.patience.ms)) { rest++; continue; }
            if (missing.length <= 64 && (await this.gone(m.signature, m.slot))) { purge(m); continue; }
            store.deleteMeta(`hole:${m.signature}`); this.holes.delete(m.signature);
            store.setMeta(`unlisted:${m.signature}`, String(m.slot)); noted++;
          }
          if (noted) {
            if (store.getMeta(LACKING) === null) store.setMeta(LACKING, new Date(this.now()).toISOString());
            this.log(`ALARM ${noted} known signature(s) are not listed and the chain does not show them dropped: kept and marked, there may be a gap beside them`);
          }
          if (!rest) { this.cuts.delete(ALL); return; }
          if (!givenUp) throw new ListingCut(ALL, `lacks ${rest} known signature(s)`);
          this.log(`ALARM ${rest} known signature(s) are not listed and the chain does not show them dropped: kept`);
        },
        onPage: () => { if (full && ++pages > this.deepest) { this.deepest = pages; this.scanned++; } },
        skip: (s, slot) => { const known = store.seen(s) || (peek && (this.peeked.has(s) || (above !== undefined && slot < above))); if (known) this.scanned++; return known; },
        onFailedOnChain: (sig, slot) => { if (!peek) { store.markSeen(sig, slot); this.failures.delete(sig); } },
        onDecoded: (d, info) => {
          if (peek) { this.peeked.add(info.signature); this.unseenRows.add(info.signature); } else { store.markSeen(info.signature, info.aside ? 0 : info.slot); store.deleteMeta(`owed:${info.signature}`); this.peeked.delete(info.signature); this.failures.delete(info.signature); }
          this.pending.delete(info.signature);
          this.lastSlot = Math.max(this.lastSlot, info.slot);
          if (d.markets.length) { found += d.markets.length; this.sampleNow = true; }
        } });
      if (peek) { this.readWaiting(); return r; }
      if (!r.truncated && !r.fetchErrors.length) for (const [source, slot] of r.listed) {
        const cur = this.listedTo(source);
        if (slot > (cur ?? -1) || (cur !== null && droppedHighSlot >= cur && slot < cur)) store.setMeta(`listed:${source}`, String(slot));
      }
      // a cut-short steady pass recorded nothing (abortIfTruncated): the next pass is a full one. A full pass ends the catch-up only when it ran clean to the end of the listing.
      if (!full && r.truncated) {
        if (look && sources.every((s) => (r.listed.get(s) ?? 0) - (this.listedTo(s) ?? 0) <= LOOK_SLOTS)) this.deepLook = true;
        this.behind = true; store.catchUp();
      }
      if (look && !r.truncated && !r.fetchErrors.length) { this.lastLook = this.now(); this.deepLook = false; await this.askOwed(); }
      this.deepest = 0;
      // read: what a listing shows again is not lacked any more
      if (listing && !r.truncated && !r.fetchErrors.length) for (const kind of ["hole:", "unlisted:"] as const) for (const sig of store.noted(kind).keys()) if (listing.has(sig)) { store.deleteMeta(kind + sig); this.holes.delete(sig); }
      let cut = false;
      for (const s of end ? [...sources, ALL] : sources) { if (this.givenUp(s)) { cut = true; store.setMeta(`skipped:listing:${s}`, new Date(this.now()).toISOString()); store.setMeta("lastSkip", String(this.now())); this.log(`ALARM the listing of ${s} did not go back to where it was read before, for ${this.cuts.get(s)!.n} passes: taken as it is, there may be a gap`); } this.cuts.delete(s); }
      if (full && r.truncated) this.log("ALARM a full pass is truncated (more than LEAN_BACKFILL_PAGES x 1000 signatures on a source): older history is not reached");
      else if (full && whole && !r.fetchErrors.length && !r.truncated) {
        if (!cut) { if (fromStart) for (const k of store.cutListings()) if (k !== LACKING) store.deleteMeta(k); if (!store.skipped()) store.deleteMeta("lastSkip"); } // whole again: only a listing from the start can show that for a gap under the marks
        store.deleteMeta("catchup"); if (store.getMeta("named") === null) store.deleteMeta("unread"); // named: something is to be read again since this pass began
        const e = store.endCleanFullPass(first, this.rereadPending); // see there: the first pass of a fresh DB re-arms the re-read, only a later clean full pass finishes it
        this.rereadPending = e.reread; this.behind = e.behind;
      }
      if (!store.noted("unlisted:").size) store.deleteMeta(LACKING);
      // no gap mark is left: the clears that had no row because of one (positionContext: an owner and a position need the whole history) are read again
      if (held && !store.skipped() && store.rereadClears()) store.setMeta("named", "a gap mark that went");
      this.readWaiting();
      this.lastPass = this.now(); this.passes++; this.lastErr = "";
      if (r.fetchErrors.length) this.fetchFailed(r.fetchErrors[0]);
      if (listing) await this.unlistedFailures(listing);
      if (whole) { if (r.truncated || r.fetchErrors.length || this.failures.size || this.cuts.size) this.unclean++; else { this.wholeAt = this.now(); this.unclean = 0; } }
      for (const u of r.ownerUnknown) store.setMeta(`ownerunknown:${u.signature}`, `${u.program} op ${u.op} account ${u.account ?? "-"}`); // audit list: distinct from the foreign-Dex skips
      if (r.signatures.length) this.log(`pass ${this.passes}: ${r.signatures.length} new signature(s), trades ${r.trades} markets ${r.markets} events ${r.events} unresolved ${r.unresolved.length} fetchErrors ${r.fetchErrors.length}${r.provenForeignTxs ? ` foreignDexTxs ${r.provenForeignTxs} (skipped: another Dex)` : ""}${r.ownerUnknown.length ? ` OWNER-UNKNOWN ${r.ownerUnknown.length} instruction(s) in ${r.ownerUnknownTxs} tx (skipped, not proven foreign: ${r.ownerUnknown.slice(0, 5).map((u) => `${u.signature.slice(0, 12)}…/${u.program}${u.op}`).join(" ")})` : ""}${r.truncated ? " TRUNCATED (more history than one pass reads: catching up)" : ""}`);
      return r;
    } catch (e) {
      if (e instanceof ListingCut) {
        if (whole) this.unclean++;
        const c = this.cuts.get(e.source); this.cuts.set(e.source, { n: (c?.n ?? 0) + 1, since: c?.since ?? this.now() });
        // the listing is doubted, so nothing is marked read and no mark moves; what it shows as newer than all that is read is still recorded, read ahead as a push is
        if (whole) await this.pass(this.o.sources, true, Number((store.db.prepare("SELECT MAX(IFNULL((SELECT MAX(slot) FROM seen), 0), IFNULL((SELECT MAX(slot) FROM lean_events), 0)) s").get() as { s: number }).s));
      }
      this.lastErr = red(String((e as Error).message ?? e)).slice(0, 200); this.log(`pass failed: ${this.lastErr}`); return null; }
  }

  /** One that could not be fetched waits for a fetch, and none comes once the listing drops it. Gone from the finalized chain: forgotten. Not shown gone: one more failed fetch, so it ends in a gap mark and not in a wait for good. */
  private async unlistedFailures(listed: ReadonlyMap<string, unknown>): Promise<void> {
    for (const [signature, f] of this.failures) {
      if (listed.has(signature)) continue;
      if (await this.gone(signature, f.slot)) this.forget(signature, f.slot);
      else this.fetchFailed({ signature, slot: f.slot, error: "no longer listed" });
    }
  }

  /**
   * A row that no pass marked read at the slot it carries is held against the finalized chain until that answers: it holds the transaction there (the row is right for good)
   * or lacks it (the row goes, as any other). A read mark at another slot, or at none (0: given up, owed), says nothing about the row.
   */
  private async checkUnseenRows(listed: ReadonlyMap<string, { slot: number }>): Promise<void> {
    const { store } = this.o;
    let asked = 0;
    for (const signature of [...this.unseenRows]) {
      const at = store.rowSlot(signature), mark = store.seenSlot(signature);
      if (at === null || mark === at) { this.unseenRows.delete(signature); continue; } // no row, or read in its place: the checks of the marks hold it from here
      const now = listed.get(signature)?.slot;
      if (mark === null && now === at) continue; // listed where it was read: the pass reads it in its place
      if (++asked > 64) return; // the rest at the next pass: those asked are now behind them
      const has = await this.onChain(signature, at);
      this.unseenRows.delete(signature);
      if (has === undefined) this.unseenRows.add(signature);
      if (has !== false) continue;
      this.forget(signature, at);
      if (mark !== null) { // it was marked read elsewhere: a pass reads back to there for it (readWaiting)
        const from = now ?? at, had = store.getMeta("unread");
        store.setMeta("unread", String(had === null ? from : Math.min(from, Number(had))));
        store.setMeta("named", signature);
      }
    }
  }
  /** the chain lacks `signature` at `slot`, and also at the slot that its rows carry: only then may they go */
  private async gone(signature: string, slot: number): Promise<boolean> {
    const at = this.o.store.rowSlot(signature);
    return (await this.notInChain(signature, slot)) && (at === null || at === slot || (await this.notInChain(signature, at)));
  }
  private forget(signature: string, slot: number): void {
    const { store, market } = this.o;
    store.dropTransaction(signature); store.deleteMeta(`owed:${signature}`); market?.data.dropSlot(slot);
    this.unseenRows.delete(signature); this.peeked.delete(signature); this.failures.delete(signature);
    this.log(`dropped block: purged ${signature} at slot ${slot}`);
  }
  private holdUnseenRows(): void {
    for (const r of this.o.store.db.prepare("SELECT signature, slot FROM (SELECT signature, slot FROM lean_events UNION ALL SELECT signature, json_extract(row, '$.slot') AS slot FROM lp_vault_events) e WHERE NOT EXISTS (SELECT 1 FROM seen s WHERE s.signature = e.signature AND s.slot = e.slot)").all() as { signature: string }[]) this.unseenRows.add(r.signature);
  }

  /** one that the node hands out again is unseen, and a full pass reads it in its place */
  private async askOwed(): Promise<void> {
    for (const sig of this.o.store.owed()) {
      let tx: unknown;
      try { tx = await this.rpc("getTransaction", [sig, { encoding: "jsonParsed", maxSupportedTransactionVersion: 1, commitment: COMMITMENT }]); } catch { continue; }
      if (tx) this.o.store.readAgain(sig);
    }
  }

  /**
   * What the finalized chain says of `signature` at `slot`. true: the block of that slot holds it. false: that block lacks it, or the first block after the slot names a parent below it (the chain passed over the slot).
   * undefined: nothing is shown. A `null` from getTransaction shows neither: a node that is behind, or lost a piece of its history, answers it, too. A block names its parent also on such a node. No answer, or an error, shows nothing.
   */
  private async onChain(signature: string, slot: number): Promise<boolean | undefined> {
    try {
      const [first] = (await this.rpc("getBlocks", [slot, slot + 500, { commitment: "finalized" }])) as number[];
      if (first === undefined) return undefined; // not finalized that far yet, or this node is behind
      const block = (await this.rpc("getBlock", [first, { commitment: "finalized", transactionDetails: first === slot ? "signatures" : "none", rewards: false, maxSupportedTransactionVersion: 1 }])) as { parentSlot?: number; signatures?: string[] } | null;
      if (first === slot) return Array.isArray(block?.signatures) ? block.signatures.includes(signature) : undefined;
      return typeof block?.parentSlot === "number" && block.parentSlot < slot ? false : undefined;
    } catch { return undefined; }
  }
  /** the finalized chain does not hold `signature` at `slot`, and shows it */
  private async notInChain(signature: string, slot: number): Promise<boolean> { return (await this.onChain(signature, slot)) === false; }

  /** something came that an earlier transaction waited for, the wallet of a seat (rememberSeats) or what a dead-leg clear is worked out from (insertLeanEvents): those transactions are unseen again, and only a full pass reaches them */
  private readWaiting(): void {
    const { store } = this.o; if (store.getMeta("named") === null) return;
    store.catchUp(); store.deleteMeta("named"); this.behind = true; this.holdUnseenRows();
  }

  /** as for a transaction: after BOTH this many passes AND this much time */
  private get patience() { return { fails: Number(this.env.LEAN_MAX_FETCH_FAILS ?? 20), ms: Number(this.env.LEAN_GIVE_UP_MS ?? 600_000) }; }
  private givenUp(source: string): boolean { const c = this.cuts.get(source), p = this.patience; return !!c && c.n >= p.fails && this.now() - c.since >= p.ms; }

  private fetchFailed(f: { signature: string; error: string; slot: number }): void {
    const { store } = this.o;
    const { fails: maxFails, ms: giveUpMs } = this.patience; // gives up only after BOTH N passes AND this much wall-clock time (a catch-up pass repeats every second)
    const prev = this.failures.get(f.signature), n = (prev?.n ?? 0) + 1, since = prev?.since ?? this.now();
    this.failures.set(f.signature, { n, since, slot: f.slot });
    this.lastErr = red(`cannot fetch ${f.signature.slice(0, 12)}… (${n}/${maxFails}): ${f.error.slice(0, 120)}`);
    // one that is on record and was only to be read again: newer ones do not wait for it for long. It is owed, not given up: asked for again with each second look (askOwed)
    const owed = store.getMeta(`owed:${f.signature}`) !== null; // let go before: it had its passes
    if (owed || (n >= maxFails && !this.peeked.has(f.signature) && store.db.prepare("SELECT 1 FROM lean_events WHERE signature=? LIMIT 1").get(f.signature))) {
      store.markSeen(f.signature, 0); store.setMeta(`owed:${f.signature}`, f.error.slice(0, 200)); this.failures.delete(f.signature); this.log(`ALARM ${f.signature} is not read again after ${n} passes, asked for again later: ${f.error.slice(0, 120)}`);
    } else if (n >= maxFails && this.now() - since >= giveUpMs) {
      store.markSeen(f.signature, 0); store.setMeta(`skipped:${f.signature}`, f.error.slice(0, 200)); store.setMeta("lastSkip", String(this.now())); this.failures.delete(f.signature);
      this.log(`ALARM gave up on ${f.signature} after ${n} passes: ${f.error.slice(0, 120)}`);
    }
  }

  // ------------------------------------------------------------------------------------------------ market data
  private async accounts(keys: string[]): Promise<{ slot: number; value: (Account | null)[] }> {
    const res = (await this.rpc("getMultipleAccounts", [keys, { encoding: "base64", commitment: COMMITMENT }])) as { context?: { slot?: number }; value: unknown[] };
    return { slot: Number(res.context?.slot ?? 0), value: res.value.map(accountOf) };
  }

  /** learn data.slotMs from the chain. Never throws and does not hold the loop up (only the first read of a database that has none is waited for, briefly); a failed or senseless answer keeps the last measured value. */
  private async learnSlotTime(): Promise<void> {
    if (this.now() - this.slotAsked < SLOT_TIME_MS) return;
    const data = this.o.market!.data, first = this.slotAsked === -Infinity && this.o.store.getMeta("slotMs") === null;
    this.slotAsked = this.now();
    const read = this.rpc("getRecentPerformanceSamples", [5]).then((samples) => {
      const ms = slotMsOf(samples);
      if (ms === null) return;
      if (Math.abs(ms / data.slotMs - 1) > 0.05) this.log(`slot time ${Math.round(ms)} ms`);
      data.slotMs = ms;
      this.o.store.setMeta("slotMs", String(ms));
    }).catch((e) => this.log(`slot time read failed (keeping ${Math.round(data.slotMs)} ms): ${red(String((e as Error).message ?? e)).slice(0, 120)}`));
    if (!first) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([read, new Promise<void>((r) => { timer = setTimeout(r, FIRST_SLOT_WAIT_MS); })]);
    clearTimeout(timer);
  }

  /** read every market, oracle cfg and source (one request per 100 accounts) */
  async sample(): Promise<void> {
    const data = this.o.market!.data;
    this.sampleNow = false; this.lastSample = this.now();
    await this.learnSlotTime();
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

  /** what only this process has: matcher answers it was pushed */
  private async extraStates(first: LeanDecoded): Promise<StateReader> {
    const { data } = this.o.market!;
    const answers = new Map<string, Uint8Array>();
    for (const u of first.unresolved) {
      const a = u.matcher;
      if (!a || !this.o.programs.propAmm?.has(a.program)) continue;
      // The write that answered this request: its quotes are what its own settings make of the request. Settings changed since then keep number and quotes, so they do not fit any more, and are not the fill's.
      const answer = data.matcherWrites(a.ctx, u64(a.request, RwReqOff.number)).find((w) => { const again = propAmmAnswer(w, a.request); return !!again && Buffer.compare(again, w) === 0; });
      if (answer) answers.set(a.ctx, answer);
    }
    return (k) => (answers.has(k) ? { post: answers.get(k) } : undefined);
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
  }
}
