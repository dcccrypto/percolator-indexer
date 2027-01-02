/**
 * rewrite-v1 market data: price samples of every market, 1-minute candles, 24 h statistics and funding, from account bytes the service reads
 * (getMultipleAccounts) or is pushed (accountSubscribe). Nothing is estimated from outside the chain and nothing unknown is written as 0.
 *
 * Funding: Core stores no funding word, but the two index accumulators move by exactly (price change, in index units) -/+ funding, scaled by
 * OI/raw on each side. So what longs paid between two samples is `dMark * 10_000 - dKLong * rawLong / oiLong`. The accumulators are
 * cumulative: a gap between samples loses no funding, only its spread over time.
 *
 * Time: a slot is not 0.4 s everywhere (devnet about 0.24 s, mainnet about 0.216 s). Every figure that turns slots into time uses `slotMs`, which the
 * service reads from the chain (live.ts).
 */
import type { DatabaseSync } from "node:sqlite";
import { PublicKey } from "@solana/web3.js";
import { PROP_AMM_CTX_SIZE } from "./propAmm.js";
import { RW_MARKET_SIZE, RwMktOff, keyAt, u64 } from "./layout.js";

const MINUTE = 60_000, HOUR = 3_600_000, DAY = 86_400_000, EIGHT_H = 28_800_000;
const K_SCALE = 10_000n;
/** ms a slot, used only until the chain has said how long one takes here */
export const NOMINAL_SLOT_MS = 400;
/** how far back the "current" funding rate looks */
const RATE_WINDOW = 5 * MINUTE;
const ADAPTER_SIZES = [432, 472], RELAY_SIZE = 352, RECORD_SIZE = 272, FEED_SIZE = 32, PUSH_FEED_SIZE = 576, MARKET_EXT = { kLong: 304, kShort: 312, oiLong: 320, oiShort: 328, rawLong: 336, rawShort: 344 } as const;
const PYTH_DISC = 0xcdf47e9d6323f122n;
export const CANDLE_SECS = [60, 300, 900, 3600, 14400, 86400] as const;
const ZERO_KEY = "11111111111111111111111111111111";

export interface Account { data: Uint8Array; owner: string }
interface SlowStats { high24hE6: string | null; low24hE6: string | null; open24hE6: string | null; since: number | null; volume24hE6: string | null; trades24h: number | null; funding8hE6: string | null; fundingPaidLast8hE6: string | null; createdAt: number | null }
/** a liquidation without a price was no trade: Core took the position away (Op 12 / 15) */
const TRADED = "NOT (is_liquidation=1 AND price IS NULL)";
const SLOW_NONE: SlowStats = { high24hE6: null, low24hE6: null, open24hE6: null, since: null, volume24hE6: null, trades24h: null, funding8hE6: null, fundingPaidLast8hE6: null, createdAt: null };
/** summed minute candles of one market over a window (see MarketData.window) */
interface Agg { since: number | null; h: number | null; l: number | null; f: number; n: number; g: number | null }
export interface OraclePrograms { launcher?: string; feedRelay?: string; oracleAdapter?: string }

interface State {
  slot: number; // context slot of the newest read
  oracleSlot: number;
  mark: string;
  status: number;
  closed?: boolean;
  kLong: string; kShort: string; oiLong: string; oiShort: string; rawLong: string; rawShort: string;
  oracleAuth: string;
  firstMs: number; // when the first sample was taken (observation)
  sampleMs: number; // time of the newest price sample
  record?: string;
  cfg?: string;
  source?: string;
  indexE6?: string;
  /** when the newest funding that could not be read was sampled (longsPaid) */
  paidUnknownMs?: number;
}
interface CandleSnap { first_ms: number; o: number; h: number; l: number; c: number; o_slot: number; c_slot: number; fund: number; fund_slots: number; fund_from: number | null }
interface RecentSample { slot: number; oracleSlot: number; at: number; t: number; mark: number; fundAdd: number; fundSlots: number; fundFrom: number | null; stateBefore: State | undefined; stateAfter: State }
const RECENT_MAX = 128;

const tag = (b: Uint8Array) => String.fromCharCode(b[0], b[1], b[2], b[3]);
const i64 = (b: Uint8Array, o: number) => BigInt.asIntN(64, u64(b, o));
const i32 = (b: Uint8Array, o: number) => new DataView(b.buffer, b.byteOffset, b.byteLength).getInt32(o, true);

/** ms a slot took over the chain's own samples (getRecentPerformanceSamples); null when they make no sense (a local chain answers with one slot in one second) */
export function slotMsOf(samples: unknown): number | null {
  if (!Array.isArray(samples) || !samples.length) return null;
  let slots = 0, secs = 0;
  for (const s of samples) { slots += Number(s?.numSlots); secs += Number(s?.samplePeriodSecs); }
  const ms = (secs * 1000) / slots;
  return slots > 0 && secs / samples.length >= 10 && ms >= 50 && ms <= 5000 ? ms : null;
}

export class MarketData {
  /** ms a slot on this network: set by the service from the chain */
  slotMs = NOMINAL_SLOT_MS;
  private readonly states = new Map<string, State>();
  /** recent price samples in memory per market, plus pre-buffer candle baselines, so dropped-fork samples can be rolled back cleanly */
  private readonly recent = new Map<string, RecentSample[]>();
  private readonly candleBase = new Map<string, CandleSnap | null>();

  /** the newest writes of each watched matcher account, by request number: a change of its settings keeps the number, so one number can have several */
  private readonly matcher = new Map<string, Map<bigint, Uint8Array[]>>();

  constructor(private readonly db: DatabaseSync, private readonly programs: OraclePrograms = {}, private readonly manifestMarkets: { market: string; cfg?: string }[] = [], private readonly now: () => number = Date.now, private readonly matcherCtxs: readonly string[] = []) {
    db.exec(`CREATE TABLE IF NOT EXISTS candles_1m (market TEXT NOT NULL, t INTEGER NOT NULL, first_ms INTEGER, o INTEGER, h INTEGER, l INTEGER, c INTEGER, o_slot INTEGER, c_slot INTEGER, fund REAL NOT NULL DEFAULT 0, fund_slots INTEGER NOT NULL DEFAULT 0, fund_from INTEGER, PRIMARY KEY (market, t));
      CREATE TABLE IF NOT EXISTS market_state (market TEXT PRIMARY KEY, state TEXT NOT NULL);`);
    db.exec("CREATE INDEX IF NOT EXISTS candles_t ON candles_1m (t)");
    for (const r of db.prepare("SELECT market, state FROM market_state").all() as { market: string; state: string }[]) this.states.set(r.market, JSON.parse(r.state));
  }

  private readonly stmts = new Map<string, ReturnType<DatabaseSync["prepare"]>>();
  private st(sql: string) { let s = this.stmts.get(sql); if (!s) { s = this.db.prepare(sql); this.stmts.set(sql, s); } return s; }

  /**
   * Write-behind: a market notification changes memory at once and its rows are written by flush() in ONE transaction (the service calls it
   * four times a second, and every reader below calls it first, so a read never misses a write). Before, each notification was three autocommit statements,
   * each re-prepared: at 200 markets that is hundreds of commits a second on the thread that also serves the API.
   * A crash loses at most the last quarter second of price samples; the market state is read again from the chain at start.
   */
  private readonly dirty = new Set<string>();
  private readonly ops: (() => void)[] = [];
  /** write everything queued; cheap when nothing is */
  flush(): void {
    if (!this.dirty.size && !this.ops.length) return;
    const own = !this.db.isTransaction;
    if (own) this.db.exec("BEGIN IMMEDIATE");
    try {
      for (const op of this.ops) op();
      const up = this.st("INSERT INTO market_state (market, state) VALUES (?,?) ON CONFLICT(market) DO UPDATE SET state=excluded.state");
      for (const m of this.dirty) { const v = this.states.get(m); if (v) up.run(m, JSON.stringify(v)); }
      if (own) this.db.exec("COMMIT");
    } catch (e) { if (own) { try { this.db.exec("ROLLBACK"); } catch { /* gone */ } } throw e; }
    this.ops.length = 0; this.dirty.clear();
  }

  private save(market: string, s: State): void {
    this.states.set(market, s);
    this.dirty.add(market);
  }

  /** the markets this indexer lists: what it recorded, plus the operator's manifest markets */
  markets(): string[] {
    const rows = (this.st("SELECT slab_address FROM markets").all() as { slab_address: string }[]).map((r) => r.slab_address);
    const all = [...new Set([...rows, ...this.manifestMarkets.map((m) => m.market)])];
    this.own = new Set(all);
    return all;
  }
  private own: Set<string> | null = null;
  /** is `key` one of this stack's markets (as of the last listing: a market recorded since is picked up by the next sample, which lists them)? */
  owns(key: string): boolean { if (!this.own) this.markets(); return this.own!.has(key); }

  private launcherRecord(market: string): string | undefined {
    const r = this.st("SELECT json_extract(row,'$.detail.launcher_record') r FROM lean_events WHERE kind='market_created' AND slab_address=?").get(market) as { r: string | null } | undefined;
    return r?.r ?? undefined;
  }

  /** the configured propAMM matcher accounts: their writes are the only record of a fill's answer, so they are watched even when the markets come by one program subscription */
  matcherAccounts(): readonly string[] { return this.matcherCtxs; }

  /** every account a sample has to read, the markets first */
  wanted(): string[] {
    const markets = this.markets().filter((m) => !this.states.get(m)?.closed);
    const rest: string[] = [];
    for (const m of markets) {
      const s = this.states.get(m);
      const cfg = s?.cfg ?? this.manifestMarkets.find((x) => x.market === m)?.cfg;
      if (cfg) rest.push(cfg);
      else { const rec = s?.record ?? this.launcherRecord(m); if (rec) rest.push(rec); }
      if (s?.source) rest.push(s.source);
    }
    return [...new Set([...markets, ...rest, ...this.matcherCtxs])];
  }

  matcherWrites(ctx: string, number: bigint): readonly Uint8Array[] { return this.matcher.get(ctx)?.get(number) ?? []; }

  /** one account's bytes at `slot` (null = the account does not exist). Unknown accounts are ignored. */
  apply(key: string, acc: Account | null, slot: number): void {
    if (!acc) {
      const s = this.states.get(key);
      // Core Op 26 CloseMarket requires activeLegs == 0 (CloseMarket.lean:22-24), so OI and rawBasis are 0 once closed.
      if (s && !s.closed && slot > s.slot) this.save(key, { ...s, closed: true, slot, oiLong: "0", oiShort: "0", rawLong: "0", rawShort: "0" });
      for (const [market, ms] of this.states) if (ms.source === key && ms.indexE6 !== undefined) this.save(market, { ...ms, indexE6: undefined });
      return;
    }
    const b = acc.data;
    if (b.length === PROP_AMM_CTX_SIZE && tag(b) === "MRET") {
      const writes = this.matcher.get(key) ?? new Map<bigint, Uint8Array[]>(), number = u64(b, 8), same = writes.get(number) ?? [];
      if (!same.some((w) => Buffer.compare(w, b) === 0)) writes.set(number, [...same.slice(-7), Uint8Array.from(b)]);
      if (writes.size > 200) writes.delete(writes.keys().next().value!);
      this.matcher.set(key, writes);
      return;
    }
    if (b.length === RW_MARKET_SIZE && tag(b) === "MKTP") return this.market(key, b, slot);
    if (b.length === RECORD_SIZE && tag(b) === "PLMR" && acc.owner === this.programs.launcher) {
      const market = keyAt(b, 40), cfg = keyAt(b, 176);
      const s = this.states.get(market);
      if (s && cfg !== ZERO_KEY && this.authorityOf(cfg, b[6]) === s.oracleAuth) this.save(market, { ...s, record: key, cfg });
      return;
    }
    if (ADAPTER_SIZES.includes(b.length) && tag(b) === "OADP" && acc.owner === this.programs.oracleAdapter) {
      const market = keyAt(b, 40), s = this.states.get(market);
      if (!s || this.authorityOf(key, 0) !== s.oracleAuth) return;
      // the raw price of the last look, before the smoothing; with a quote leg it is their ratio
      const base = u64(b, 344), quote = u64(b, 400);
      const index = (b[7] & 1) === 0 ? base : quote > 0n ? (base * 1_000_000n) / quote : 0n;
      this.save(market, { ...s, cfg: key, source: undefined, indexE6: index > 0n ? index.toString() : undefined });
      return;
    }
    if (b.length === RELAY_SIZE && tag(b) === "FRLY" && acc.owner === this.programs.feedRelay) {
      const market = keyAt(b, 232), s = this.states.get(market);
      if (!s || this.authorityOf(key, 1) !== s.oracleAuth) return;
      this.save(market, { ...s, cfg: key, source: keyAt(b, b[6] === 1 ? 72 : 40) });
      return;
    }
    const index = sourcePrice(b);
    for (const [market, s] of this.states) if (s.source === key) this.save(market, { ...s, indexE6: index?.toString() });
  }

  private authorityOf(cfg: string, oracleClass: number): string | null {
    const program = oracleClass === 1 ? this.programs.feedRelay : this.programs.oracleAdapter;
    if (!program) return null;
    return PublicKey.findProgramAddressSync([Buffer.from(oracleClass === 1 ? "frly" : "orac"), new PublicKey(cfg).toBuffer()], new PublicKey(program))[0].toBase58();
  }

  /** Purge any recent candle/state samples from a dropped confirmed slot. */
  dropSlot(droppedSlot: number): void {
    for (const key of [...this.recent.keys()]) {
      this.rollbackSamples(key, (s) => s.slot === droppedSlot || s.oracleSlot === droppedSlot);
    }
    this.slowMemo = null;
  }

  private rollbackSamples(key: string, isDropped: (s: RecentSample) => boolean): boolean {
    const buf = this.recent.get(key);
    if (!buf || !buf.some(isDropped)) return false;
    this.flush();
    const affected = new Set<number>();
    for (const s of buf) affected.add(s.t);
    const kept = buf.filter((s) => !isDropped(s));
    const baseline = buf[0].stateBefore;
    let cur = baseline ? { ...baseline } : undefined;
    const rebuilt = new Map<number, CandleSnap | null>();
    for (const t of affected) {
      const base = this.candleBase.get(`${key}:${t}`) ?? null;
      rebuilt.set(t, base ? { ...base } : null);
    }
    const newBuf: RecentSample[] = [];
    for (const s of kept) {
      const before = cur ? { ...cur } : undefined;
      const next: State = {
        ...s.stateAfter,
        firstMs: cur ? cur.firstMs : s.stateAfter.firstMs,
        paidUnknownMs: cur?.paidUnknownMs,
      };
      let c = rebuilt.get(s.t) ?? null;
      if (!c) {
        c = { first_ms: s.at, o: s.mark, h: s.mark, l: s.mark, c: s.mark, o_slot: s.oracleSlot, c_slot: s.oracleSlot, fund: 0, fund_slots: 0, fund_from: null };
      } else {
        c.first_ms = Math.min(c.first_ms, s.at);
        if (s.oracleSlot < c.o_slot) { c.o = s.mark; c.o_slot = s.oracleSlot; }
        c.h = Math.max(c.h, s.mark);
        c.l = Math.min(c.l, s.mark);
        if (s.oracleSlot > c.c_slot) { c.c = s.mark; c.c_slot = s.oracleSlot; }
      }
      let fundAdd = 0, fundSlots = 0, fundFrom: number | null = null;
      if (before && before.mark !== "0" && s.oracleSlot > before.oracleSlot) {
        const paid = longsPaid(before, next);
        if (paid === null) next.paidUnknownMs = s.at;
        else {
          fundAdd = Number((paid * 100n * 1_000_000n) / BigInt(s.mark)) / 1_000_000;
          fundSlots = s.oracleSlot - before.oracleSlot;
          fundFrom = before.sampleMs;
          c.fund += fundAdd;
          c.fund_slots += fundSlots;
          c.fund_from = c.fund_from === null ? fundFrom : Math.min(c.fund_from, fundFrom);
        }
      }
      rebuilt.set(s.t, c);
      newBuf.push({ ...s, fundAdd, fundSlots, fundFrom, stateBefore: before, stateAfter: next });
      cur = next;
    }
    const del = this.st("DELETE FROM candles_1m WHERE market=? AND t=?");
    const rep = this.st("INSERT OR REPLACE INTO candles_1m (market,t,first_ms,o,h,l,c,o_slot,c_slot,fund,fund_slots,fund_from) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)");
    for (const [t, c] of rebuilt) {
      if (!c) this.ops.push(() => del.run(key, t));
      else this.ops.push(() => rep.run(key, t, c.first_ms, c.o, c.h, c.l, c.c, c.o_slot, c.c_slot, c.fund, c.fund_slots, c.fund_from));
      this.hourMemo.delete(Math.floor(t / HOUR) * HOUR);
    }
    if (newBuf.length) this.recent.set(key, newBuf);
    else this.recent.delete(key);
    for (const t of affected) if (!newBuf.some((x) => x.t === t)) this.candleBase.delete(`${key}:${t}`);
    if (cur) this.save(key, cur);
    else {
      this.states.delete(key);
      this.dirty.delete(key);
      this.ops.push(() => this.st("DELETE FROM market_state WHERE market=?").run(key));
    }
    this.slowMemo = null;
    return true;
  }

  private market(key: string, b: Uint8Array, slot: number): void {
    let prev = this.states.get(key);
    if (prev && slot < prev.slot) return; // an older read than the one already applied
    const now = this.now();
    const mark = u64(b, RwMktOff.markPrice), oracleSlot = Number(u64(b, RwMktOff.lastOracleSlot));
    if (prev && oracleSlot < prev.oracleSlot) {
      // Core NewPrice.lean requires lastOracleSlot to strictly increase on any canonical chain:
      // seeing a smaller oracleSlot at slot >= prev.slot proves intermediate samples came from a dropped fork.
      this.rollbackSamples(key, (s) => s.oracleSlot > oracleSlot);
      prev = this.states.get(key);
    }
    const word = (o: number) => u64(b, o).toString();
    const next: State = {
      ...(prev ?? { firstMs: now, sampleMs: 0 }),
      slot, oracleSlot, mark: mark.toString(), status: b[RwMktOff.status], closed: false, oracleAuth: keyAt(b, RwMktOff.oracleAuth),
      kLong: word(MARKET_EXT.kLong), kShort: word(MARKET_EXT.kShort), oiLong: word(MARKET_EXT.oiLong), oiShort: word(MARKET_EXT.oiShort), rawLong: word(MARKET_EXT.rawLong), rawShort: word(MARKET_EXT.rawShort),
    };
    if (mark > 0n && (!prev || oracleSlot > prev.oracleSlot)) {
      // the time of the price, not of the read
      const at = now - Math.round(Math.max(0, slot - oracleSlot) * this.slotMs);
      next.sampleMs = at;
      const t = Math.floor(at / MINUTE) * MINUTE, m = Number(mark);
      const bk = `${key}:${t}`;
      if (!this.candleBase.has(bk)) {
        this.flush();
        const cur = this.st("SELECT first_ms, o, h, l, c, o_slot, c_slot, fund, fund_slots, fund_from FROM candles_1m WHERE market=? AND t=?").get(key, t) as CandleSnap | undefined;
        this.candleBase.set(bk, cur ? { ...cur } : null);
      }
      const up = this.st(`INSERT INTO candles_1m (market,t,first_ms,o,h,l,c,o_slot,c_slot) VALUES (?1,?2,?3,?4,?4,?4,?4,?5,?5) ON CONFLICT(market,t) DO UPDATE SET
        first_ms=MIN(first_ms,?3), o=CASE WHEN ?5<o_slot THEN ?4 ELSE o END, o_slot=MIN(o_slot,?5), h=MAX(h,?4), l=MIN(l,?4), c=CASE WHEN ?5>c_slot THEN ?4 ELSE c END, c_slot=MAX(c_slot,?5)`);
      this.ops.push(() => up.run(key, t, at, m, oracleSlot));
      this.hourMemo.delete(Math.floor(t / HOUR) * HOUR); // a late sample may land in an hour already summed
      let fundAdd = 0, fundSlots = 0, fundFrom: number | null = null;
      if (prev && prev.mark !== "0") {
        const paid = longsPaid(prev, next);
        if (paid === null) next.paidUnknownMs = at;
        else {
          const fund = this.st("UPDATE candles_1m SET fund=fund+?, fund_slots=fund_slots+?, fund_from=MIN(COALESCE(fund_from,?3),?3) WHERE market=?4 AND t=?5");
          fundAdd = Number(paid * 100n * 1_000_000n / mark) / 1_000_000; fundSlots = oracleSlot - prev.oracleSlot; fundFrom = prev.sampleMs;
          this.ops.push(() => fund.run(fundAdd, fundSlots, fundFrom, key, t));
        }
      }
      const buf = this.recent.get(key) ?? [];
      buf.push({ slot, oracleSlot, at, t, mark: m, fundAdd, fundSlots, fundFrom, stateBefore: prev ? { ...prev } : undefined, stateAfter: { ...next } });
      if (buf.length > RECENT_MAX) {
        const ev = buf.shift()!;
        const ek = `${key}:${ev.t}`;
        if (!buf.some((x) => x.t === ev.t)) this.candleBase.delete(ek);
        else {
          const b0 = this.candleBase.get(ek) ?? null;
          const b1: CandleSnap = b0 ? {
            first_ms: Math.min(b0.first_ms, ev.at), o: ev.oracleSlot < b0.o_slot ? ev.mark : b0.o, o_slot: Math.min(b0.o_slot, ev.oracleSlot),
            h: Math.max(b0.h, ev.mark), l: Math.min(b0.l, ev.mark), c: ev.oracleSlot > b0.c_slot ? ev.mark : b0.c, c_slot: Math.max(b0.c_slot, ev.oracleSlot),
            fund: b0.fund + ev.fundAdd, fund_slots: b0.fund_slots + ev.fundSlots,
            fund_from: ev.fundFrom === null ? b0.fund_from : b0.fund_from === null ? ev.fundFrom : Math.min(b0.fund_from, ev.fundFrom),
          } : { first_ms: ev.at, o: ev.mark, h: ev.mark, l: ev.mark, c: ev.mark, o_slot: ev.oracleSlot, c_slot: ev.oracleSlot, fund: ev.fundAdd, fund_slots: ev.fundSlots, fund_from: ev.fundFrom };
          this.candleBase.set(ek, b1);
        }
      }
      this.recent.set(key, buf);
    }
    this.save(key, next);
  }

  /** trade rows of a market since `since` (ms): one per fill, closes and liquidations by a trade included. `complete` = false when a fill could not be read. */
  private fills(market: string, since: number): { rows: { at: number; notional: bigint }[]; unknown: number[] } {
    const iso = new Date(since).toISOString();
    const rows = this.st(`SELECT size, price, created_at FROM trades WHERE slab_address=? AND created_at>=? AND ${TRADED}`).all(market, iso) as { size: string | null; price: number; created_at: string }[];
    const unknown = (this.st("SELECT block_time b FROM lean_events WHERE kind='unresolved_fill' AND (slab_address=? OR slab_address IS NULL) AND block_time>=? AND json_extract(row,'$.detail.unknown') IS NULL").all(market, iso) as { b: string }[]).map((r) => Date.parse(r.b));
    return this.fillsFrom(rows, unknown);
  }
  private fillsFrom(rows: readonly { size: string | null; price: number; created_at: string }[], unresolved: number[]): { rows: { at: number; notional: bigint }[]; unknown: number[] } {
    const unknown = [...unresolved], out: { at: number; notional: bigint }[] = [];
    for (const r of rows) {
      const size = r.size === null ? null : BigInt(r.size);
      if (size === null || !(r.price > 0)) { unknown.push(Date.parse(r.created_at)); continue; }
      out.push({ at: Date.parse(r.created_at), notional: ((size < 0n ? -size : size) * BigInt(Math.round(r.price * 1e6))) / 1_000_000n });
    }
    return { rows: out, unknown };
  }

  /** [market, mark (E6, text) | null, age of the price in ms | null] of every listed market, from memory: the stream sends the ones that changed */
  marks(at: number = this.now()): [string, string | null, number | null][] {
    return this.markets().map((m) => { const s = this.states.get(m); return [m, s && s.mark !== "0" ? s.mark : null, s && s.sampleMs > 0 ? Math.max(0, at - s.sampleMs) : null]; });
  }

  /**
   * Aggregates of the minute candles of every market over [from, now): high, low, first sample, funding paid and slots, earliest funding gap.
   * Whole hours inside the window come from a memo (an hour that is over does not change; a late write drops its entry), only the two edges are read as minute rows.
   * Summing 24 h of minute rows for 200 markets (288,000 rows) took 200 ms of every rebuild on the thread that serves the API; now it reads about 24,000.
   */
  private readonly hourMemo = new Map<number, Map<string, Agg>>();
  private aggRows(from: number, to: number): Map<string, Agg> {
    const out = new Map<string, Agg>();
    if (from >= to) return out;
    for (const r of this.st("SELECT market, MIN(first_ms) since, MAX(h) h, MIN(l) l, SUM(fund) f, SUM(fund_slots) n, MIN(fund_from) g FROM candles_1m WHERE t>=? AND t<? GROUP BY market").all(from, to) as { market: string; since: number | null; h: number | null; l: number | null; f: number | null; n: number | null; g: number | null }[])
      out.set(r.market, { since: r.since, h: r.h, l: r.l, f: r.f ?? 0, n: r.n ?? 0, g: r.g });
    return out;
  }
  private hourAgg(hour: number): Map<string, Agg> {
    let m = this.hourMemo.get(hour);
    if (!m) { m = this.aggRows(hour, hour + HOUR); this.hourMemo.set(hour, m); for (const k of this.hourMemo.keys()) if (k < hour - 26 * HOUR) this.hourMemo.delete(k); }
    return m;
  }
  private window(from: number, now: number): Map<string, Agg> {
    const firstFull = Math.ceil(from / HOUR) * HOUR, lastFull = Math.floor(now / HOUR) * HOUR, parts: Map<string, Agg>[] = [];
    if (firstFull >= lastFull) parts.push(this.aggRows(from, Number.MAX_SAFE_INTEGER));
    else {
      parts.push(this.aggRows(from, firstFull));
      for (let h = firstFull; h < lastFull; h += HOUR) parts.push(this.hourAgg(h));
      parts.push(this.aggRows(lastFull, Number.MAX_SAFE_INTEGER));
    }
    const out = new Map<string, Agg>();
    for (const part of parts) for (const [k, a] of part) {
      const b = out.get(k);
      if (!b) { out.set(k, { ...a }); continue; }
      b.since = b.since === null ? a.since : a.since === null ? b.since : Math.min(b.since, a.since);
      b.h = b.h === null ? a.h : a.h === null ? b.h : Math.max(b.h, a.h);
      b.l = b.l === null ? a.l : a.l === null ? b.l : Math.min(b.l, a.l);
      b.f += a.f; b.n += a.n;
      b.g = b.g === null ? a.g : a.g === null ? b.g : Math.min(b.g, a.g);
    }
    return out;
  }

  /** GET /lean/market-stats. `complete` = the transaction history is read up to now (else volume and trade count are unknown).
   *  One pass per table for ALL markets (the old code ran about eight queries per market: at 200 markets, 100k trades and 200k events it took 6.2 s on the thread that serves the API). */
  stats(complete: boolean, slowMaxAgeMs = 0): { asOf: number; slot: number | null; markets: Record<string, unknown> } {
    this.flush();
    const now = this.now(), markets: Record<string, unknown> = {};
    // The 24 h and 8 h figures (high, low, volume, funding) move slowly and cost 100 ms to rebuild at 200 markets: they are reused for `slowMaxAgeMs`.
    // Everything that is a price or a position (mark, open interest, status, age of the price) is read from memory on every call.
    if (!this.slowMemo || this.slowMemo.complete !== complete || now - this.slowMemo.at >= slowMaxAgeMs || now < this.slowMemo.at) this.slowMemo = { at: now, complete, by: this.slow(now, complete) };
    const slow = this.slowMemo.by;
    let slot = 0;
    for (const m of this.markets()) {
      const s = this.states.get(m), sl = slow.get(m) ?? SLOW_NONE;
      if (s) slot = Math.max(slot, s.slot);
      const mark = s && s.mark !== "0" ? BigInt(s.mark) : null;
      const oi = (v: string | undefined) => (v === undefined ? null : v === "0" ? "0" : mark === null ? null : ((BigInt(v) * mark) / 1_000_000n).toString());
      markets[m] = {
        markE6: mark?.toString() ?? null,
        indexE6: s?.indexE6 ?? null,
        high24hE6: sl.high24hE6,
        low24hE6: sl.low24hE6,
        open24hE6: sl.open24hE6,
        since: sl.since,
        volume24hE6: sl.volume24hE6,
        trades24h: sl.trades24h,
        oiLongE6: oi(s?.oiLong),
        oiShortE6: oi(s?.oiShort),
        funding8hE6: sl.funding8hE6,
        fundingPaidLast8hE6: sl.fundingPaidLast8hE6,
        createdAt: sl.createdAt,
        // how old the price is (ms): the time of the newest price sample of this market. null = never sampled. A page that shows a mark as current must look at this.
        markAgeMs: s && s.sampleMs > 0 ? Math.max(0, now - s.sampleMs) : null,
        status: !s ? "setup" : s.closed || s.status >= 2 ? "ended" : s.status === 1 ? "closing" : mark === null ? "setup" : "live",
      };
    }
    return { asOf: now, slot: slot || null, markets };
  }
  private slowMemo: { at: number; complete: boolean; by: Map<string, SlowStats> } | null = null;

  /** the slow part of stats(): one pass per table for ALL markets (the old code ran about eight queries per market) */
  private slow(now: number, complete: boolean): Map<string, SlowStats> {
    const cutMin = Math.floor((now - DAY) / MINUTE) * MINUTE, iso = new Date(now - DAY).toISOString(), out = new Map<string, SlowStats>();
    const win = this.window(cutMin, now), rate = this.window(now - RATE_WINDOW, now), paid = this.window(now - EIGHT_H, now);
    const created = new Map<string, number | null>();
    for (const r of this.st("SELECT slab_address s, block_time b FROM lean_events WHERE kind='market_created' AND slab_address IS NOT NULL ORDER BY slot DESC").all() as { s: string; b: string | null }[]) created.set(r.s, r.b ? Date.parse(r.b) : null); // newest first, so the earliest wins
    const tradesBy = new Map<string, { size: string | null; price: number; created_at: string }[]>();
    for (const r of this.st(`SELECT slab_address s, size, price, created_at FROM trades WHERE created_at>=? AND ${TRADED}`).all(iso) as { s: string; size: string | null; price: number; created_at: string }[]) { const l = tradesBy.get(r.s); if (l) l.push(r); else tradesBy.set(r.s, [r]); }
    const unresolvedBy = new Map<string | null, number[]>();
    for (const r of this.st("SELECT slab_address s, block_time b FROM lean_events WHERE kind='unresolved_fill' AND block_time>=? AND json_extract(row,'$.detail.unknown') IS NULL").all(iso) as { s: string | null; b: string }[]) { const l = unresolvedBy.get(r.s); if (l) l.push(Date.parse(r.b)); else unresolvedBy.set(r.s, [Date.parse(r.b)]); }
    const open = this.st("SELECT o FROM candles_1m WHERE market=? AND t>=? ORDER BY t LIMIT 1");
    for (const m of this.markets()) {
      const s = this.states.get(m), createdAt = created.get(m) ?? null;
      const w0 = win.get(m), r0 = rate.get(m), p0 = paid.get(m);
      const w = { since: w0?.since ?? null, h: w0?.h ?? null, l: w0?.l ?? null, rf: r0?.f ?? null, rn: r0?.n ?? null, pf: p0?.f ?? null, pg: p0?.g ?? null, pn: p0?.n ?? null };
      const o = w.since === null ? null : (open.get(m, cutMin) as { o: number }).o;
      const fills = this.fillsFrom(tradesBy.get(m) ?? [], [...(unresolvedBy.get(m) ?? []), ...(unresolvedBy.get(null) ?? [])]);
      const known = complete && fills.unknown.length === 0;
      // the 8 h sum is whole only when sampling reaches back that far (or to the market's birth) and no gap straddles the start
      const watched = !!s && (s.firstMs <= now - EIGHT_H || (createdAt !== null && s.firstMs - createdAt <= 30_000));
      const whole = watched && !!w.pn && (w.pg === null || w.pg >= now - EIGHT_H - MINUTE) && !(s.paidUnknownMs !== undefined && s.paidUnknownMs > now - EIGHT_H - MINUTE);
      const rateKnown = !!w.rn && !(s?.paidUnknownMs !== undefined && s.paidUnknownMs > now - RATE_WINDOW - MINUTE);
      out.set(m, {
        high24hE6: w.h === null ? null : String(w.h),
        low24hE6: w.l === null ? null : String(w.l),
        open24hE6: o === null ? null : String(o),
        since: w.since,
        volume24hE6: known ? fills.rows.reduce((a, f) => a + f.notional, 0n).toString() : null,
        trades24h: known ? fills.rows.length : null,
        funding8hE6: rateKnown ? String(Math.round((w.rf! / w.rn!) * (EIGHT_H / this.slotMs))) : null, // per slot, times the slots in 8 h of clock time
        fundingPaidLast8hE6: whole ? String(Math.round(w.pf!)) : null,
        createdAt,
      });
    }
    return out;
  }

  /** GET /lean/candles: at most 500 buckets before `before` (ms, exclusive), oldest first. A bucket without a sample is left out. */
  candles(market: string, secs: number, before: number | undefined, complete: boolean): { t: number; o: string; h: string; l: string; c: string; v: string | null }[] {
    this.flush();
    const ms = secs * 1000, end = Math.floor((before ?? this.now() + ms) / ms) * ms;
    const rows = this.st("SELECT t, o, h, l, c FROM candles_1m WHERE market=? AND t<? AND t>=? ORDER BY t").all(market, end, end - 500 * ms) as { t: number; o: number; h: number; l: number; c: number }[];
    const out = new Map<number, { t: number; o: number; h: number; l: number; c: number }>();
    for (const r of rows) {
      const t = Math.floor(r.t / ms) * ms, b = out.get(t);
      if (!b) out.set(t, { ...r, t });
      else { b.h = Math.max(b.h, r.h); b.l = Math.min(b.l, r.l); b.c = r.c; }
    }
    if (!out.size) return [];
    const fills = this.fills(market, Math.min(...out.keys()));
    return [...out.values()].map((b) => {
      const within = (at: number) => at >= b.t && at < b.t + ms;
      const v = !complete || fills.unknown.some(within) ? null : fills.rows.filter((f) => within(f.at)).reduce((a, f) => a + f.notional, 0n).toString();
      return { t: b.t, o: String(b.o), h: String(b.h), l: String(b.l), c: String(b.c), v };
    });
  }
}

/**
 * What longs paid (index units per unit; negative = received) between two samples of one market; null = the samples do not say it.
 * A side's accumulator moves by OI / raw of the full step; by the full step when the side is empty (raw 0); not at all when its OI is cut to nothing (NewPrice.lean `up`, `down`).
 * So only a side whose share is the same at both samples can be read, whatever the other one did.
 */
function longsPaid(a: State, b: State): bigint | null {
  const moved = (BigInt(b.mark) - BigInt(a.mark)) * K_SCALE;
  /** the full step as this side's accumulator shows it, plus its share ratio [oi, raw] */
  const step = (oi: "oiLong" | "oiShort", raw: "rawLong" | "rawShort", k: "kLong" | "kShort"): { v: bigint; p: [bigint, bigint] } | null => {
    const [p, q] = [a, b].map((s): [bigint, bigint] => { const o = BigInt(s[oi]), r = BigInt(s[raw]); return r === 0n || o >= r ? [1n, 1n] : [o, r]; });
    if (p[0] === 0n || p[0] * q[1] !== q[0] * p[1]) return null;
    return { v: ((BigInt(b[k]) - BigInt(a[k])) * p[1]) / p[0], p };
  };
  const long = step("oiLong", "rawLong", "kLong");
  const short = step("oiShort", "rawShort", "kShort");
  if (long !== null && short !== null) {
    // NewPrice.lean: when neither side was cut between samples, long and short steps are equal and opposite (up to floor/ceil rounding on a cut ratio).
    const sum = long.v + short.v;
    const diff = sum < 0n ? -sum : sum;
    const slots = BigInt(Math.max(1, b.oracleSlot - a.oracleSlot));
    const tol = long.p[0] === long.p[1] && short.p[0] === short.p[1] ? 0n : slots * (long.p[1] / long.p[0] + short.p[1] / short.p[0] + 2n);
    if (diff > tol) return null;
    return moved - long.v;
  }
  if (long !== null) return moved - long.v;
  return short === null ? null : moved + short.v;
}

/** the price of a feed account: a FeedRelay pushed FEED record, a PushFeed record (the last price that was sent, before the relay's smoothing), or a fully verified Pyth PriceUpdateV2, in E6 */
export function sourcePrice(b: Uint8Array): bigint | null {
  if ((b.length === FEED_SIZE && tag(b) === "FEED") || (b.length === PUSH_FEED_SIZE && tag(b) === "PFR2")) return u64(b, 8) > 0n ? u64(b, 8) : null;
  if (b.length < 133 || u64(b, 0) !== PYTH_DISC || b[40] !== 1) return null;
  const price = i64(b, 73), e = i32(b, 89) + 6;
  if (price <= 0n || e < -18 || e > 18) return null;
  const v = e >= 0 ? price * 10n ** BigInt(e) : price / 10n ** BigInt(-e);
  return v > 0n ? v : null;
}
