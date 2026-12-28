/**
 * Local (SQLite, node:sqlite) implementation of the Lean recorder writers + the read side of the history API.
 * For a self-hosted devnet indexer that has no Supabase: the same rows the Supabase writers get, idempotent on
 * keys: trades (tx_signature, leg_index, slab_address); markets slab_address; events (signature, ix_index, inner_index, kind); lp events (signature, ix_index).
 * Rows are stored as JSON next to the columns the API filters on; nothing is recomputed here (accounting lives in decode.ts).
 */
import { DatabaseSync } from "node:sqlite";
import type { IndexerMarketRow } from "../db/insertMarketRow.js";
import type { IndexerTradeRow } from "../db/insertTradeRow.js";
import type { LeanEventRow, PositionContext } from "./types.js";
import type { SeatOwner } from "./seats.js";
import type { LeanRecorderDeps } from "../services/leanRecorder.js";
import type { LpVaultEvent } from "../lpVault/decoder.js";

const min0 = (x: bigint) => (x < 0n ? x : 0n);
/** what one recorded event did to a portfolio's position: a signed number of contracts; "cut" = a share of it may be gone; "gone" = all of it; "lost" = nobody knows; "none" */
type Move = bigint | "cut" | "gone" | "lost" | "none";
function moveOf(r: { slab: string | null; kind: string; subject: string | null; amount: string | null; d: string }, pfl: string): Move {
  const d = JSON.parse(r.d ?? "{}") as Record<string, unknown>;
  if (r.kind === "fill") {
    const q = BigInt(r.amount ?? "0"), buys = d.taker_is_buying;
    if (d.long_portfolio === pfl) return q; // long_portfolio = who buys
    if (d.short_portfolio === pfl) return -q;
    if (typeof buys !== "boolean") return "lost";
    return r.subject === pfl ? (buys ? q : -q) : d.lp_portfolio === pfl ? (buys ? -q : q) : "lost";
  }
  if (r.kind === "liquidation") return r.subject === pfl && d.mode === "broke" ? "gone" : "cut"; // a takeover is told too: "lost" for its taker, see below
  if (r.kind === "dead_leg_cleared") return "gone";
  if (r.kind !== "unresolved_fill") return "lost"; // an RC Split / Drain
  const p = d.portfolios as string[] | undefined;
  if (d.op !== "Liquidate") return !p || p.includes(pfl) ? "lost" : "none";
  // a close that is told: [the loser] of a Core Op 12, [the loser, the taker] of a takeover. A Core Op 12 over several markets names none (slab null), and closed all of the position or nothing
  return !p ? "lost" : p[1] === pfl ? "lost" : p[0] === pfl && p.length === 1 && r.slab !== null ? "gone" : "cut";
}

export class LocalLeanStore {
  readonly db: DatabaseSync;
  constructor(path: string) {
    this.db = new DatabaseSync(path);
    this.db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=1000;
      CREATE TABLE IF NOT EXISTS trades (tx_signature TEXT NOT NULL, leg_index INTEGER NOT NULL, slab_address TEXT NOT NULL, trader TEXT NOT NULL, side TEXT, size TEXT, price REAL, fee REAL, is_liquidation INTEGER NOT NULL DEFAULT 0, created_at TEXT, kind TEXT, row TEXT NOT NULL, PRIMARY KEY (tx_signature, leg_index, slab_address));
      CREATE INDEX IF NOT EXISTS trades_trader ON trades (trader, created_at);
      CREATE INDEX IF NOT EXISTS trades_slab ON trades (slab_address, created_at);
      CREATE TABLE IF NOT EXISTS markets (slab_address TEXT PRIMARY KEY, status TEXT NOT NULL, row TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS lean_events (signature TEXT NOT NULL, ix_index INTEGER NOT NULL, inner_index INTEGER NOT NULL, kind TEXT NOT NULL, slab_address TEXT, actor TEXT, subject TEXT, amount TEXT, slot INTEGER, block_time TEXT, row TEXT NOT NULL, PRIMARY KEY (signature, ix_index, inner_index, kind));
      CREATE INDEX IF NOT EXISTS ev_actor ON lean_events (actor, slot);
      CREATE INDEX IF NOT EXISTS ev_slab ON lean_events (slab_address, slot);
      CREATE TABLE IF NOT EXISTS lp_vault_events (signature TEXT NOT NULL, ix_index INTEGER NOT NULL, row TEXT NOT NULL, PRIMARY KEY (signature, ix_index));
      CREATE TABLE IF NOT EXISTS seen (signature TEXT PRIMARY KEY, slot INTEGER);
      CREATE TABLE IF NOT EXISTS seats (seat TEXT PRIMARY KEY, wallet TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);`);
    this.migrate();
    this.indexes();
  }
  /** Bumped by every write that changed a row the API serves: the response cache (api.ts) is valid only for the version it was filled at. */
  version = 0;
  private readonly stmts = new Map<string, ReturnType<DatabaseSync["prepare"]>>();
  /** a prepared statement, made once */
  private st(sql: string) { let s = this.stmts.get(sql); if (!s) { s = this.db.prepare(sql); this.stmts.set(sql, s); } return s; }
  /**
   * Indexes that match the read side exactly (data-path-1224: at 200 markets / 100k trades / 200k events the unindexed `events?kind=` / `?actor=` /
   * unfiltered `trades` read 0.7-1.7 s each, a full scan and sort per request). Each serves ONE query shape, newest first, so a request reads `limit` index entries.
   * The older, narrower indexes are dropped: the new ones start with the same columns.
   */
  private indexes(): void {
    this.db.exec(`
      CREATE INDEX IF NOT EXISTS trades_trader_v2 ON trades (trader, created_at DESC, tx_signature DESC, leg_index DESC);
      CREATE INDEX IF NOT EXISTS trades_slab_v2 ON trades (slab_address, created_at DESC, tx_signature DESC, leg_index DESC);
      CREATE INDEX IF NOT EXISTS trades_recent ON trades (created_at DESC, tx_signature DESC, leg_index DESC);
      CREATE INDEX IF NOT EXISTS ev_actor_v2 ON lean_events (actor, slot DESC, ix_index DESC, inner_index DESC);
      CREATE INDEX IF NOT EXISTS ev_subject ON lean_events (subject, slot DESC, ix_index DESC, inner_index DESC);
      CREATE INDEX IF NOT EXISTS ev_slab_v2 ON lean_events (slab_address, slot DESC, ix_index DESC, inner_index DESC);
      CREATE INDEX IF NOT EXISTS ev_kind_v2 ON lean_events (kind, slot DESC, ix_index DESC, inner_index DESC);
      CREATE INDEX IF NOT EXISTS ev_short ON lean_events (json_extract(row,'$.detail.short_portfolio'), slot) WHERE kind='fill';
      CREATE INDEX IF NOT EXISTS ev_lp ON lean_events (json_extract(row,'$.detail.lp_portfolio'), slot) WHERE kind='fill';
      CREATE INDEX IF NOT EXISTS ev_kind_slab ON lean_events (kind, slab_address, slot DESC);
      DROP INDEX IF EXISTS trades_trader; DROP INDEX IF EXISTS trades_slab; DROP INDEX IF EXISTS ev_actor; DROP INDEX IF EXISTS ev_slab;`);
    this.db.exec("ANALYZE");
  }
  /** Existing stores: add trades.kind when missing. Nothing else happens at open: a tool or test that opens the DB first must not consume the re-read below. */
  private migrate(): void {
    const cols = (this.db.prepare("PRAGMA table_info(trades)").all() as { name: string }[]).map((c) => c.name);
    if (!cols.includes("kind")) this.db.exec("ALTER TABLE trades ADD COLUMN kind TEXT");
    const m = (this.db.prepare("PRAGMA table_info(markets)").all() as { name: string }[]).map((c) => c.name);
    if (!m.includes("indexed_at")) this.db.exec("ALTER TABLE markets ADD COLUMN indexed_at INTEGER NOT NULL DEFAULT 0");
  }
  /**
   * Re-read of the transactions decoded before the wind-down close existed (market_winddown / dead_leg_cleared events written without owner and size,
   * unresolved_fill markers written without the portfolios they concern). Called by the SERVICE at start-up, i.e. by the process that runs the new code:
   * drops those event rows and the `seen` marks of their transactions and sets `catchup`, so the next full pass decodes them again (every other writer is idempotent).
   * The persisted flag `winddown_close_v2` is set by finishReread() only after such a pass ran clean to the end, so an interrupted pass repeats at the next start,
   * whichever process opened the DB first. Returns true when a re-read is (still) pending.
   */
  startReread(): boolean {
    if (this.getMeta("winddown_close_v2") !== null) return false;
    const sigs = "SELECT DISTINCT signature FROM lean_events WHERE kind IN ('dead_leg_cleared','market_winddown','unresolved_fill')";
    this.db.exec(`DELETE FROM seen WHERE signature IN (${sigs}); DELETE FROM lean_events WHERE kind IN ('dead_leg_cleared','market_winddown','unresolved_fill') AND json_extract(row,'$.detail.unknown') IS NULL`); // a close that has its row stays told until it is written anew (forgetCloses)
    if (this.getMeta("backfilled") !== null) this.setMeta("catchup", new Date().toISOString());
    return true;
  }
  /**
   * Re-read of the RiskController FastFills that an older decoder recorded as `unresolved_fill` + a false `rc_drain`, or without their order number: drops every row and the `seen` mark of those
   * transactions, the `seen` marks of the ones that opened their portfolios (they name the seats' wallets), and sets `catchup`, so the next full pass decodes them again, oldest first.
   * The same for the closes that sent their Core Trade under op 16, 22 or 23. Rows of Core Op 12 in them are written anew then (`forgetCloses`); all others stay, and those under a seat are renamed to its wallet.
   * Called by the service at start-up. It needs no flag: what is decoded now does not match any more. Returns the number of transactions.
   */
  rereadFastFills(): number {
    const old = `SELECT signature s, row FROM lean_events WHERE (kind='unresolved_fill' AND json_extract(row,'$.detail.reason') LIKE 'Core Trade under RiskController op 14 %') OR (kind='unresolved_fill' AND (${[16, 22, 23].map((op) => `json_extract(row,'$.detail.reason') LIKE 'Core Trade under RiskController op ${op} %'`).join(" OR ")})) OR (kind='fill' AND json_extract(row,'$.detail.via')='FastFill' AND json_extract(row,'$.detail.order_number') IS NULL)`;
    this.db.exec(`BEGIN; CREATE TEMP TABLE reread AS SELECT DISTINCT s FROM (${old});
      CREATE TEMP TABLE reread_pfl AS SELECT DISTINCT p.value p FROM (${old}) o, json_each(json_array(json_extract(o.row,'$.detail.portfolios[0]'), json_extract(o.row,'$.detail.portfolios[1]'), json_extract(o.row,'$.detail.taker_portfolio'))) p WHERE p.value IS NOT NULL;`);
    try {
      const n = (this.db.prepare("SELECT COUNT(*) c FROM reread").get() as { c: number }).c;
      if (n) {
        this.db.exec(`DELETE FROM seen WHERE signature IN (SELECT s FROM reread) OR signature IN (SELECT signature FROM lean_events WHERE kind='portfolio_open' AND subject IN (SELECT p FROM reread_pfl));
          DELETE FROM trades WHERE is_liquidation=0 AND tx_signature IN (SELECT s FROM reread); DELETE FROM lean_events WHERE kind<>'liquidation' AND signature IN (SELECT s FROM reread);`);
        if (this.getMeta("backfilled") !== null) this.setMeta("catchup", new Date().toISOString());
        this.version++;
      }
      this.nameSeats();
      this.db.exec("DROP TABLE reread; DROP TABLE reread_pfl; COMMIT");
      return n;
    } catch (e) { this.db.exec("ROLLBACK"); throw e; }
  }
  /** a seat is nobody's wallet: liquidation and wind-down rows written under it while its wallet was not known go under the wallet. All known seats, or one that has just become known */
  private nameSeats(seat?: string): void {
    const one = seat === undefined ? "" : " AND s.seat=?", which = seat === undefined ? [] : [seat];
    const renamed = this.st("UPDATE trades SET trader=s.wallet, row=json_set(trades.row,'$.trader',s.wallet) FROM seats s WHERE trades.trader=s.seat" + one).run(...which).changes;
    this.st("UPDATE lean_events SET actor=s.wallet, row=json_set(lean_events.row,'$.actor',s.wallet) FROM seats s WHERE lean_events.actor=s.seat AND kind IN ('liquidation','dead_leg_cleared')" + one).run(...which);
    if (renamed) this.version++;
  }
  /** the full pass after startReread() ended clean: the re-read is done */
  finishReread(): void { if (this.getMeta("winddown_close_v2") === null) this.setMeta("winddown_close_v2", new Date().toISOString()); }
  /**
   * The end of a pass that ran clean to the end of the listing (the service calls it; `first` = `backfilled` was not set when the pass began, `reread` = startReread() returned true).
   * The re-read is finished only by a full pass AFTER `backfilled`: the close rows need the history known complete (netPosition), so the first pass of a fresh DB wrote none,
   * and setting `backfilled` re-arms the re-read (the clears of this pass are decoded again by the next full pass, `behind`). Returns the new `reread` / `behind`.
   */
  endCleanFullPass(first: boolean, reread: boolean): { reread: boolean; behind: boolean } {
    if (!first) { if (reread) this.finishReread(); return { reread: false, behind: false }; }
    this.setMeta("backfilled", new Date().toISOString());
    if (reread) { this.startReread(); return { reread: true, behind: true }; }
    return { reread: false, behind: false };
  }
  /** Lookups of what this store recorded earlier (see PositionContext). */
  positionContext(): PositionContext {
    const owner = this.st("SELECT actor FROM lean_events WHERE kind='portfolio_open' AND subject=? AND actor IS NOT NULL ORDER BY slot LIMIT 1");
    const wd = this.st("SELECT MIN(slot) s FROM lean_events WHERE kind='market_winddown' AND slab_address=?");
    const q = (sql: string) => this.st(sql);
    // ANY liquidation of the market (not only of this portfolio): its ADL cuts the effective size of every leg on the other side with no row and no event naming them
    const liquidated = q("SELECT 1 FROM lean_events WHERE kind='liquidation' AND slab_address=? AND slot<=? AND json_extract(row,'$.detail.by_trade') IS NULL LIMIT 1");
    // a Liquidate the decoder could not resolve (live: always) on this market, or with the market not known; any other unresolved fill that names this portfolio, or names none
    const unresolvedFill = q("SELECT 1 FROM lean_events WHERE kind='unresolved_fill' AND slot<=? AND (slab_address IS NULL OR slab_address=?) AND (json_extract(row,'$.detail.op') LIKE 'Liquidate%' OR json_extract(row,'$.detail.portfolios') IS NULL OR EXISTS (SELECT 1 FROM json_each(json_extract(row,'$.detail.portfolios')) WHERE value=?)) LIMIT 1");
    // an RC Split / Drain moved up to 4 atoms of this portfolio's leg through a Core Trade that has no fill row
    const rcMoved = q("SELECT 1 FROM lean_events WHERE kind IN ('rc_split','rc_drain') AND slab_address=? AND slot<=? AND (subject=? OR json_extract(row,'$.detail.lp_portfolio')=?) LIMIT 1");
    // the portfolio was the short side of a bilateral fill (the row is the long side's) or the LP side of a matcher / RC fill: its leg changed with no row of its own
    const otherSide = q("SELECT 1 FROM lean_events WHERE kind='fill' AND slab_address=?1 AND slot<=?2 AND ((json_extract(row,'$.detail.short_portfolio')=?3 AND json_extract(row,'$.detail.via') IS NULL) OR json_extract(row,'$.detail.lp_portfolio')=?3 OR json_extract(row,'$.detail.other_portfolio')=?3) LIMIT 1");
    const lastClear = q("SELECT MAX(slot) s FROM lean_events WHERE kind='dead_leg_cleared' AND subject=? AND slab_address=? AND slot<=? AND signature<>?");
    const sameSlot = q("SELECT 1 FROM lean_events WHERE kind='fill' AND subject=? AND slab_address=? AND slot=? LIMIT 1");
    const fillEvents = q("SELECT COUNT(*) c FROM lean_events WHERE kind='fill' AND subject=? AND slab_address=? AND slot>? AND slot<?");
    const fills = q("SELECT t.side side, t.size size, t.is_liquidation liq FROM lean_events e JOIN trades t ON t.tx_signature=e.signature AND t.slab_address=e.slab_address AND t.leg_index=json_extract(e.row,'$.detail.fill_ordinal') WHERE e.kind='fill' AND e.subject=? AND e.slab_address=? AND e.slot>? AND e.slot<? AND t.kind IS NULL AND t.size IS NOT NULL");
    // the stack's own accounts, from what was recorded under its dex (market_created / portfolio_open / vault_init are written only for it): a market, a portfolio, a vault registry, a Launcher record
    const own = q("SELECT 1 FROM lean_events WHERE (kind='market_created' AND slab_address=?1) OR (kind='portfolio_open' AND subject=?1) OR (kind='vault_init' AND subject=?1) OR (kind='market_created' AND json_extract(row,'$.detail.launcher_record')=?1) LIMIT 1");
    const byRecord = q("SELECT slab_address s FROM lean_events WHERE kind='market_created' AND json_extract(row,'$.detail.launcher_record')=? AND slab_address IS NOT NULL LIMIT 1");
    const opened = q("SELECT MIN(slot) s FROM lean_events WHERE kind='portfolio_open' AND subject=?");
    // all that can have moved this portfolio's position in the market, or cut it: fills that name it, every liquidation (its own row or `by_trade` = a fill too), fills that could not be read, clears
    const col = (index: string) => `SELECT slot, slab_address slab, kind, subject, amount, json_extract(row,'$.detail') d FROM lean_events INDEXED BY ${index} WHERE signature<>?5 AND slot>=?1 AND slot<=?2 AND `, short = "json_extract(row,'$.detail.short_portfolio')", lp = "json_extract(row,'$.detail.lp_portfolio')";
    // each part names its index: a market has hundreds of thousands of fills, a seat a few
    const moves = q([
      col("ev_subject") + "slab_address=?3 AND subject=?4 AND kind IN ('fill','rc_split','rc_drain','dead_leg_cleared')", // the fill of a taker, a buyer, a seat
      col("ev_short") + `slab_address=?3 AND subject<>?4 AND kind='fill' AND ${short}=?4`, col("ev_lp") + `slab_address=?3 AND subject<>?4 AND kind='fill' AND ${short} IS NOT ?4 AND ${lp}=?4`, // of the other side
      col("ev_kind_slab") + `slab_address=?3 AND subject<>?4 AND kind IN ('rc_split','rc_drain') AND ${lp}=?4`,
      col("ev_kind_slab") + "slab_address=?3 AND kind='liquidation' AND json_extract(row,'$.detail.by_trade') IS NULL", col("ev_kind_slab") + "slab_address=?3 AND kind='unresolved_fill'", col("ev_kind_slab") + "slab_address IS NULL AND kind='unresolved_fill'",
    ].join(" UNION ALL ") + " ORDER BY 1");
    return {
      marketOfLauncherRecord: (r) => (byRecord.get(r) as { s: string } | undefined)?.s ?? null,
      ownsAccount: (k) => !!own.get(k),
      ownerOfPortfolio: (p) => (owner.get(p) as { actor: string } | undefined)?.actor ?? null,
      windDownSlot: (slab) => (wd.get(slab) as { s: number | null } | undefined)?.s ?? null,
      netPosition: (pfl, slab, at) => {
        // the fills are only a position when they are all of it: history read from the start (a full backfill, nothing given up on), nothing that moved this portfolio without a row
        if (this.getMeta("backfilled") === null || this.skipped() > 0) return null;
        if (liquidated.get(slab, at.slot) || unresolvedFill.get(at.slot, slab, pfl) || rcMoved.get(slab, at.slot, pfl, pfl) || otherSide.get(slab, at.slot, pfl)) return null;
        const c = (lastClear.get(pfl, slab, at.slot, at.signature) as { s: number | null }).s ?? -1;
        if (sameSlot.get(pfl, slab, at.slot) || (c >= 0 && sameSlot.get(pfl, slab, c))) return null; // order inside a slot is not recorded
        const rows = fills.all(pfl, slab, c, at.slot) as { side: string; size: string; liq: number }[];
        if (rows.length !== (fillEvents.get(pfl, slab, c, at.slot) as { c: number }).c) return null; // a fill event without its trade row
        let n = 0n;
        // a liquidation row names the side of the closed position: the trade went the other way
        for (const f of rows) n += (f.side === "long" ? BigInt(f.size) : f.side === "short" ? -BigInt(f.size) : 0n) * (f.liq ? -1n : 1n);
        return n;
      },
      heldSide: (pfl, slab, size, at) => {
        // the record is whole: a full backfill, nothing given up on, no listing cut; and it has the opening of this portfolio
        if (this.getMeta("backfilled") === null || this.getMeta("hole") !== null || this.skipped() > 0) return null;
        const from = (opened.get(pfl) as { s: number | null }).s; // null: no opening on record, then nothing below finds a row and no side follows
        // where the position can be: a fill moves both ends. A liquidation of another portfolio cuts the other side of the market by a share that nothing says: an end that is not beyond 0 moves to 0, so a side never turns round
        let lo = 0n, hi = 0n, known = true, fills = 0n;
        const bySlot = new Map<number, Move[]>();
        for (const r of moves.all(from, at.slot, slab, pfl, at.signature) as (Parameters<typeof moveOf>[0] & { slot: number })[]) bySlot.set(r.slot, [...(bySlot.get(r.slot) ?? []), moveOf(r, pfl)]);
        for (const [slot, all] of bySlot) {
          const by = all.filter((m): m is bigint => typeof m === "bigint"), cut = all.includes("cut"), gone = all.includes("gone"), lost = all.includes("lost") || (gone && by.length > 0); // the order inside a slot is not recorded
          if (slot === at.slot) { if (by.length || gone || lost) return null; continue; }
          if (lost) known = false;
          else if (gone) { lo = hi = 0n; known = true; fills = 0n; }
          else if (cut) { lo = min0(lo); hi = -min0(-hi); for (const q of by) if (q < 0n) lo += q; else hi += q; }
          else for (const q of by) { lo += q; hi += q; }
          fills += BigInt(by.length);
        }
        if (!known) return null;
        // on a side that was cut Core rounds the contracts of each fill down: `fills` atoms of room
        const fits = (a: bigint, b: bigint) => (size === null ? b + fills > 0n : b + fills >= size && a - fills <= size), long = fits(lo, hi), short = fits(-hi, -lo);
        return long === short ? null : long ? "long" : "short";
      },
    };
  }
  /** any recorded work at all (a fresh file has none): the cluster binding of the service uses it for stores made before the binding existed */
  hasHistory(): boolean { return ["seen", "trades", "markets", "lean_events"].some((t) => !!this.db.prepare(`SELECT 1 FROM ${t} LIMIT 1`).get()); }
  seen(sig: string): boolean { return !!this.st("SELECT 1 FROM seen WHERE signature=?").get(sig); }
  markSeen(sig: string, slot: number): void { this.st("INSERT OR IGNORE INTO seen (signature, slot) VALUES (?,?)").run(sig, slot); }
  /** the dex accounts named by recorded InitDex events (the dex of every stack this store has held) */
  recordedDexes(): string[] { return (this.db.prepare("SELECT DISTINCT subject FROM lean_events WHERE kind='dex_init' AND subject IS NOT NULL").all() as { subject: string }[]).map((r) => r.subject); }
  setMeta(k: string, v: string): void { this.st("INSERT INTO meta (k,v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v").run(k, v); }
  deleteMeta(k: string): void { this.st("DELETE FROM meta WHERE k=?").run(k); }
  getMeta(k: string): string | null { return (this.st("SELECT v FROM meta WHERE k=?").get(k) as { v: string } | undefined)?.v ?? null; }
  skipped(): number { return (this.st("SELECT COUNT(*) c FROM meta WHERE k LIKE 'skipped:%'").get() as { c: number }).c; }
  private countsAt = 0;
  private countsMemo: Record<string, number> = {};
  /** row counts of the tables; a COUNT(*) of five tables cost 60 ms at 200k events, so the answer is reused for 2 s (writes that changed a table drop it) */
  counts(maxAgeMs = 2000): Record<string, number> {
    if (this.version === this.countsVersion && Date.now() - this.countsAt < maxAgeMs) return this.countsMemo;
    const n = (t: string) => (this.st(`SELECT COUNT(*) c FROM ${t}`).get() as { c: number }).c;
    this.countsMemo = { trades: n("trades"), markets: n("markets"), events: n("lean_events"), lpVaultEvents: n("lp_vault_events"), transactions: n("seen") };
    this.countsAt = Date.now(); this.countsVersion = this.version;
    return this.countsMemo;
  }
  private countsVersion = -1;

  /**
   * Run `fn` (the writers of ONE decoded transaction and its `seen` mark) as ONE database transaction: one commit instead of one per row.
   * `fn` only awaits things that resolve in the same turn (the writers are synchronous), so no request is served between BEGIN and COMMIT.
   * Nested calls join the outer transaction. Any throw rolls everything back (the transaction is decoded again on the next pass).
   */
  private depth = 0;
  async transaction<T>(fn: () => Promise<T>): Promise<T> {
    if (this.depth > 0) return fn();
    this.depth = 1;
    try { this.db.exec("BEGIN"); const r = await fn(); this.db.exec("COMMIT"); return r; }
    catch (e) { try { this.db.exec("ROLLBACK"); } catch { /* already rolled back */ } throw e; }
    finally { this.depth = 0; }
  }

  deps(): LeanRecorderDeps {
    const insM = this.st("INSERT OR IGNORE INTO markets (slab_address, status, row, indexed_at) VALUES (?,?,?,?)");
    const updM = this.st("UPDATE markets SET status=?, row=json_set(row,'$.status',?) WHERE slab_address=?");
    const insT = this.st("INSERT OR IGNORE INTO trades (tx_signature, leg_index, slab_address, trader, side, size, price, fee, is_liquidation, created_at, kind, row) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)");
    const insE = this.st("INSERT OR IGNORE INTO lean_events (signature, ix_index, inner_index, kind, slab_address, actor, subject, amount, slot, block_time, row) VALUES (?,?,?,?,?,?,?,?,?,?,?)");
    const seatOf = this.st("SELECT wallet FROM seats WHERE seat=?"), insS = this.st("INSERT OR IGNORE INTO seats (seat, wallet) VALUES (?,?)"); // a seat has one wallet for good
    const ofCore = "kind='liquidation' AND json_extract(row,'$.detail.by_trade') IS NULL"; // by Core Op 12 / 15
    const dropT = this.st("DELETE FROM trades WHERE tx_signature=? AND is_liquidation=1 AND leg_index>=1000"), dropE = this.st(`DELETE FROM lean_events WHERE signature=? AND ((${ofCore}) OR (kind='unresolved_fill' AND json_extract(row,'$.detail.op')='Liquidate'))`);
    // what moves a position (a fill, a close, a cut) and is recorded after a close that came after it on the chain (a listing had left it out): that close's side was read from a record without it, so it is unknown now, and told
    const later = this.st(`SELECT row FROM lean_events WHERE ${ofCore} AND (slab_address=?1 OR ?1 IS NULL) AND slot>=?2 AND signature<>?3 AND json_extract(row,'$.detail.leg_index') IS NOT NULL AND json_extract(row,'$.detail.victim_side') IS NOT NULL`);
    const noSideT = this.st("UPDATE trades SET side=NULL, row=json_set(row,'$.side',NULL) WHERE tx_signature=? AND leg_index=? AND slab_address=?"), noSideE = this.st("UPDATE lean_events SET row=json_set(row,'$.detail.victim_side',NULL) WHERE signature=? AND ix_index=? AND inner_index=? AND kind='liquidation'");
    const dropMark = this.st("DELETE FROM lean_events WHERE signature=? AND ix_index=? AND inner_index=? AND kind='unresolved_fill'");
    const lateFill = (e: LeanEventRow): void => {
      const d = e.detail as Record<string, unknown>;
      if (!["fill", "rc_split", "rc_drain", "dead_leg_cleared", "liquidation", "unresolved_fill"].includes(e.kind) || d.by_trade) return;
      const names = new Set([e.subject, d.long_portfolio, d.short_portfolio, d.lp_portfolio, ...((d.portfolios as string[] | undefined) ?? [])]), all = json(d);
      for (const r of later.all(e.slab_address, e.slot, e.signature) as { row: string }[]) {
        const x = JSON.parse(r.row) as LeanEventRow, y = x.detail as { leg_index: number; call_inner: number; takeover_portfolio?: string }, own = names.has(x.subject);
        const m = own || !["fill", "rc_split", "rc_drain", "dead_leg_cleared"].includes(e.kind) ? moveOf({ slab: e.slab_address, kind: e.kind, subject: e.subject, amount: e.amount, d: all }, x.subject!) : "none";
        if (m === "none" || (m === "cut" && x.slot === e.slot)) continue; // as `heldSide` reads it
        noSideT.run(x.signature, y.leg_index, x.slab_address); noSideE.run(x.signature, x.ix_index, x.inner_index);
        const t: LeanEventRow = { ...x, inner_index: y.call_inner, kind: "unresolved_fill", actor: null, subject: null, amount: null, detail: { op: "Liquidate", reason: "what came before it was recorded only after it: the side is not known", portfolios: [x.subject, ...(y.takeover_portfolio ? [y.takeover_portfolio] : [])], unknown: [...(x.amount === null ? ["size"] : []), "side"] } };
        dropMark.run(t.signature, t.ix_index, t.inner_index);
        insE.run(t.signature, t.ix_index, t.inner_index, t.kind, t.slab_address, null, null, null, t.slot, t.block_time, json(t));
      }
    };
    const insL = this.st("INSERT OR IGNORE INTO lp_vault_events (signature, ix_index, row) VALUES (?,?,?)");
    const bump = <T extends number>(n: T): T => { if (n > 0) this.version++; return n; };
    const json = (o: unknown) => JSON.stringify(o, (_k, v) => (typeof v === "bigint" ? v.toString() : v));
    return {
      positionContext: this.positionContext(),
      walletOfSeat: (seat) => (seatOf.get(seat) as { wallet: string } | undefined)?.wallet ?? null,
      rememberSeats: (seats: readonly SeatOwner[]) => { for (const s of seats) if (insS.run(s.seat, s.wallet).changes) this.nameSeats(s.seat); },
      transaction: (fn) => this.transaction(fn),
      forgetCloses: (sig) => { dropT.run(sig); dropE.run(sig); },
      insertMarketRow: async (row: IndexerMarketRow) => { const r = insM.run(row.slab_address, row.status, json(row), Date.now()); return bump(Number(r.changes)) ? "inserted" : "exists"; },
      setMarketStatus: async (slab, status) => bump(Number(updM.run(status, status, slab).changes)) > 0,
      insertTradeRows: async (rows: IndexerTradeRow[]) => rows.filter((t) => bump(Number(insT.run(t.tx_signature ?? "", t.leg_index, t.slab_address, t.trader, t.side, t.size === null ? null : String(t.size), t.price, t.fee, t.is_liquidation ? 1 : 0, t.created_at ?? null, t.kind ?? null, json(t)).changes)) > 0),
      insertLeanEvents: async (rows: readonly LeanEventRow[]) => { let n = 0; for (const e of rows) if (insE.run(e.signature, e.ix_index, e.inner_index, e.kind, e.slab_address, e.actor, e.subject, e.amount, e.slot, e.block_time, json(e)).changes) { n++; lateFill(e); } return bump(n); },
      upsertLpVaultEvents: async (_network: string, events: readonly LpVaultEvent[]) => { for (const e of events) insL.run(e.signature, e.ixIndex, json(e)); },
    };
  }

  // ------------------------------------------------------------------ read side (API)
  /** the body of GET /lean/trades as JSON text (newest first): the stored row text is joined, not parsed and written again */
  tradesJson(q: { trader?: string; market?: string; limit: number }): string {
    const w: string[] = [], a: (string | number)[] = [];
    if (q.trader) { w.push("trader=?"); a.push(q.trader); }
    if (q.market) { w.push("slab_address=?"); a.push(q.market); }
    const rows = this.st(`SELECT json_set(row,'$.kind',COALESCE(kind,'trade')) j FROM trades ${w.length ? "WHERE " + w.join(" AND ") : ""} ORDER BY created_at DESC, tx_signature DESC, leg_index DESC LIMIT ?`).all(...a, q.limit) as { j: string }[]; // additive: `kind` is "trade" for an ordinary fill
    return `{"trades":[${rows.map((r) => r.j).join(",")}]}`;
  }
  trades(q: { trader?: string; market?: string; limit: number }): unknown[] { return JSON.parse(this.tradesJson(q)).trades; }
  /** newest first; `since` = only rows written after that unix ms (their `indexedAt`) */
  marketsJson(limit: number, since = -1): string {
    const rows = this.st("SELECT row, status, indexed_at FROM markets WHERE indexed_at>? ORDER BY rowid DESC LIMIT ?").all(since, limit) as { row: string; status: string; indexed_at: number }[];
    return `{"markets":[${rows.map((r) => JSON.stringify({ ...JSON.parse(r.row), status: r.status, indexedAt: r.indexed_at })).join(",")}]}`;
  }
  markets(limit: number, since = -1): unknown[] { return JSON.parse(this.marketsJson(limit, since)).markets; }
  /** the body of GET /lean/events as JSON text. An actor filter is two index reads (as actor, as subject), merged newest first: `actor=? OR subject=?` was a full scan. */
  eventsJson(q: { actor?: string; market?: string; kind?: string; limit: number }): string {
    const w: string[] = [], a: (string | number)[] = [];
    if (q.market) { w.push("slab_address=?"); a.push(q.market); }
    if (q.kind) { w.push("kind=?"); a.push(q.kind); }
    const rest = w.length ? " AND " + w.join(" AND ") : "", order = "ORDER BY slot DESC, ix_index DESC, inner_index DESC";
    let sql: string, args: (string | number)[];
    if (q.actor) {
      sql = `SELECT row FROM (SELECT * FROM (SELECT row, slot, ix_index, inner_index FROM lean_events WHERE actor=?${rest} ${order} LIMIT ?) UNION SELECT * FROM (SELECT row, slot, ix_index, inner_index FROM lean_events WHERE subject=?${rest} ${order} LIMIT ?)) ${order} LIMIT ?`;
      args = [q.actor, ...a, q.limit, q.actor, ...a, q.limit, q.limit];
    } else { sql = `SELECT row FROM lean_events ${w.length ? "WHERE " + w.join(" AND ") : ""} ${order} LIMIT ?`; args = [...a, q.limit]; }
    const rows = this.st(sql).all(...args) as { row: string }[];
    return `{"events":[${rows.map((r) => r.row).join(",")}]}`;
  }
  events(q: { actor?: string; market?: string; kind?: string; limit: number }): unknown[] { return JSON.parse(this.eventsJson(q)).events; }
}
