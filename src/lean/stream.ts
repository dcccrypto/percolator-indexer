/**
 * GET /lean/stream: one Server-Sent-Events connection per browser instead of a poll per component.
 *
 *   event: hello   data {"asOf":ms,"id":"<trade>.<market>"}                  first, so the client knows where the stream stands
 *   event: trade   data <the row of GET /lean/trades>      id "<trade>.<market>"   a new trade row (filters: ?trader= ?market=)
 *   event: market  data <the row of GET /lean/markets>     id "<trade>.<market>"   a market newly listed
 *   event: marks   data {"asOf":ms,"m":[[market,markE6,markAgeMs],..]}        changed marks only, at most once a second, no id
 *   event: reset   data {"why":..}                          the client missed more than the server can replay: read the lists again, then go on from the id of hello
 *   event: beat    data {"asOf":ms,"slot":n|null,"passAgeMs":ms|null,"ws":"up"|"down"|"off"}  every 5 s to everybody, no id: this server is alive and its chain view is passAgeMs old (an SSE comment is invisible to a browser's EventSource, so a page cannot tell a quiet market from a dead feed without this)
 * Filters: ?trader=A,B and ?market=X,Y take up to 8 comma-separated values each (a wallet and its seat accounts).
 * Resume: a client that reconnects sends `Last-Event-ID` (EventSource does it by itself); every row after that id is replayed, in order, each once.
 * The id is the pair of row numbers (trades, markets) the database had reached, so it survives a restart of the indexer (rows are never renumbered). It counts in
 * one file only: an id of another one gets `reset` if it is ahead of this file or more than 1,000 rows behind, and else the rows after that number, which can be some twice or some too few.
 * What it is NOT: the source for anything a signature depends on (positions, margin, order limits): those are read from the chain.
 */
import type http from "node:http";
import type { LocalLeanStore } from "./local-store.js";
import type { MarketData } from "./marketData.js";

const REPLAY_MAX = 1000, HEARTBEAT_MS = 15_000, BEAT_MS = 5_000, MAX_FILTER = 8, PUMP_MS = 100, MARKS_MS = 1000, MAX_CLIENTS = 5000;

/** bytes queued for one slow reader before it is dropped */
export const MAX_QUEUED = 1_000_000;
interface Client {
  /** dropped (too slow): never added again */
  dead?: boolean; res: http.ServerResponse; trader?: Set<string>; market?: Set<string>; lastWrite: number }
/** "a,b" -> {a,b}; at most MAX_FILTER values of at most 64 chars; empty / absent = no filter */
export const filterSet = (v: string | null): Set<string> | undefined => { const l = (v ?? "").split(",").map((x) => x.trim()).filter((x) => x && x.length <= 64).slice(0, MAX_FILTER); return l.length ? new Set(l) : undefined; };

export class StreamHub {
  private readonly clients = new Set<Client>();
  private tradeMark: number;
  private marketMark: number;
  private timers: NodeJS.Timeout[] = [];
  private lastVersion = -1;
  private readonly lastMarks = new Map<string, string>();
  sent = 0;

  constructor(private readonly store: LocalLeanStore, private readonly data: MarketData | null, private readonly now: () => number = Date.now, private readonly corsOrigin: (origin: string | undefined) => string | null = () => "*", private readonly beatInfo: () => { slot: number | null; passAgeMs: number | null; ws: "up" | "down" | "off" } = () => ({ slot: null, passAgeMs: null, ws: "off" })) {
    this.tradeMark = this.max("trades"); this.marketMark = this.max("markets");
  }
  private max(table: "trades" | "markets"): number { return Number((this.store.db.prepare(`SELECT COALESCE(MAX(rowid),0) m FROM ${table}`).get() as { m: number }).m); }

  get size(): number { return this.clients.size; }
  /** where the stream stands now: a list built at this id plus a stream resumed from it misses nothing */
  id(): string { return `${this.tradeMark}.${this.marketMark}`; }

  start(): void {
    this.timers.push(setInterval(() => this.pump(), PUMP_MS), setInterval(() => this.marks(), MARKS_MS), setInterval(() => this.heartbeat(), HEARTBEAT_MS), setInterval(() => this.beat(), BEAT_MS));
    for (const t of this.timers) t.unref();
  }
  stop(): void { for (const t of this.timers) clearInterval(t); this.timers = []; for (const c of this.clients) { try { c.res.end(); } catch { /* gone */ } } this.clients.clear(); }

  /** a new connection */
  attach(req: http.IncomingMessage, res: http.ServerResponse, q: URLSearchParams): void {
    if (this.clients.size >= MAX_CLIENTS) { res.writeHead(503, { "retry-after": "5" }); res.end(); return; }
    const acao = this.corsOrigin(req.headers.origin as string | undefined);
    res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-store", connection: "keep-alive", "x-accel-buffering": "no", ...(acao ? { "access-control-allow-origin": acao } : {}) });
    req.socket.setTimeout(0); req.socket.setNoDelay(true);
    const c: Client = { res, trader: filterSet(q.get("trader")), market: filterSet(q.get("market")), lastWrite: this.now() };
    res.write("retry: 1000\n\n");
    const last = String(req.headers["last-event-id"] ?? q.get("lastEventId") ?? "");
    const m = /^(\d+)\.(\d+)$/.exec(last);
    let ok = true;
    if (m) ok = this.replay(c, Number(m[1]), Number(m[2]));
    if (!m || !ok) this.write(c, "hello", { asOf: this.now(), id: this.id(), ...(m && !ok ? { reset: true } : {}) }, this.id());
    if (c.dead) return;
    this.clients.add(c);
    this.sendBeat(c);
    this.sendMarks(c); // a client that joins (or comes back) gets every current mark: only changed ones are pushed afterwards
    req.on("close", () => this.clients.delete(c));
  }

  /** rows after the client's id; false = it is too far behind (or from another database): `reset` was sent */
  private replay(c: Client, tradeFrom: number, marketFrom: number): boolean {
    if (tradeFrom > this.tradeMark || marketFrom > this.marketMark) { this.write(c, "reset", { why: "id is ahead of this database" }, this.id()); return false; }
    const trades = this.tradeRows(tradeFrom, this.tradeMark, REPLAY_MAX + 1), markets = this.marketRows(marketFrom, this.marketMark, REPLAY_MAX + 1);
    if (trades.length > REPLAY_MAX || markets.length > REPLAY_MAX) { this.write(c, "reset", { why: "more than the server replays" }, this.id()); return false; }
    let t = tradeFrom, mk = marketFrom;
    for (const r of trades) { t = r.rowid; if (this.wants(c, r)) this.write(c, "trade", r.j, `${t}.${mk}`, true); }
    for (const r of markets) { mk = r.rowid; this.write(c, "market", r.j, `${this.tradeMark}.${mk}`, true); }
    this.write(c, "hello", { asOf: this.now(), id: this.id() }, this.id());
    return true;
  }

  private tradeRows(after: number, upTo: number, limit: number) {
    return this.store.db.prepare("SELECT rowid, trader, slab_address, json_set(row,'$.kind',COALESCE(kind,'trade')) j FROM trades WHERE rowid>? AND rowid<=? ORDER BY rowid LIMIT ?").all(after, upTo, limit) as { rowid: number; trader: string; slab_address: string; j: string }[];
  }
  private marketRows(after: number, upTo: number, limit: number) {
    return (this.store.db.prepare("SELECT rowid, row, status, indexed_at FROM markets WHERE rowid>? AND rowid<=? ORDER BY rowid LIMIT ?").all(after, upTo, limit) as { rowid: number; row: string; status: string; indexed_at: number }[])
      .map((r) => ({ rowid: r.rowid, j: JSON.stringify({ ...JSON.parse(r.row), status: r.status, indexedAt: r.indexed_at }) }));
  }
  private wants(c: Client, r: { trader: string; slab_address: string }): boolean { return (!c.trader || c.trader.has(r.trader)) && (!c.market || c.market.has(r.slab_address)); }

  private write(c: Client, event: string, data: unknown, id?: string, raw = false): void {
    const body = raw ? String(data) : JSON.stringify(data);
    try { c.res.write(`event: ${event}\n${id ? `id: ${id}\n` : ""}data: ${body}\n\n`); c.lastWrite = this.now(); this.sent++; this.limit(c); } catch { this.clients.delete(c); }
  }

  /** send what the database got since the last call (called every 100 ms while rows changed) */
  pump(): void {
    if (this.store.version === this.lastVersion) return;
    this.lastVersion = this.store.version;
    const hiT = this.max("trades"), hiM = this.max("markets");
    if (hiT === this.tradeMark && hiM === this.marketMark) return;
    for (const r of this.tradeRows(this.tradeMark, hiT, 5000)) { this.tradeMark = r.rowid; for (const c of this.clients) if (this.wants(c, r)) this.write(c, "trade", r.j, this.id(), true); }
    this.tradeMark = Math.max(this.tradeMark, 0);
    for (const r of this.marketRows(this.marketMark, hiM, 5000)) { this.marketMark = r.rowid; for (const c of this.clients) this.write(c, "market", r.j, this.id(), true); }
  }

  /** changed marks, at most once a second to everybody */
  marks(): void {
    if (!this.data || !this.clients.size) return;
    const changed: [string, string | null, number | null][] = [];
    const at = this.now();
    for (const [m, mark, age] of this.data.marks(at)) { const sig = `${mark}`; if (this.lastMarks.get(m) !== sig) { this.lastMarks.set(m, sig); changed.push([m, mark, age]); } }
    if (!changed.length) return;
    const text = `event: marks\ndata: ${JSON.stringify({ asOf: at, m: changed })}\n\n`;
    for (const c of this.clients) { try { c.res.write(text); c.lastWrite = at; this.sent++; this.limit(c); } catch { this.clients.delete(c); } }
  }

  /** a reader that does not read is dropped once about 1 MB is queued for it; it resumes by id when it comes back */
  private limit(c: Client): void { if (c.res.writableLength > MAX_QUEUED) { c.dead = true; this.clients.delete(c); try { c.res.destroy(); } catch { /* gone */ } } }
  private sendMarks(c: Client): void {
    if (!this.data) return;
    const at = this.now(), all = this.data.marks(at).map(([m, mark, age]) => [m, mark, age]);
    if (all.length) { try { c.res.write(`event: marks\ndata: ${JSON.stringify({ asOf: at, m: all })}\n\n`); c.lastWrite = at; this.sent++; } catch { this.clients.delete(c); } }
  }
  /** the same beat to everybody every BEAT_MS (and to a client that joins): it is what lets a page prove its numbers are current */
  beat(): void { for (const c of [...this.clients]) this.sendBeat(c); }
  private sendBeat(c: Client): void {
    const at = this.now(), b = this.beatInfo();
    try { c.res.write(`event: beat\ndata: ${JSON.stringify({ asOf: at, slot: b.slot, passAgeMs: b.passAgeMs, ws: b.ws })}\n\n`); c.lastWrite = at; this.sent++; this.limit(c); } catch { this.clients.delete(c); }
  }
  private heartbeat(): void { const t = this.now(); for (const c of this.clients) if (t - c.lastWrite >= HEARTBEAT_MS - 100) { try { c.res.write(": hb\n\n"); c.lastWrite = t; } catch { this.clients.delete(c); } } }
}
