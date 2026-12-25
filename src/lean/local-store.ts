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
import type { LeanRecorderDeps } from "../services/leanRecorder.js";
import type { LpVaultEvent } from "../lpVault/decoder.js";

/** the rules by which fills and liquidations are recorded; a new value = the rows of an existing store are not trusted by positions.ts */
const RULES = "r593d";
/** inner_index of the marker of a transaction that could not be read again */
const LOST_INNER = 3_000_000;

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
      CREATE TABLE IF NOT EXISTS listed (one INTEGER PRIMARY KEY CHECK (one=1), slot INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS unread (signature TEXT PRIMARY KEY, slot INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS reread (signature TEXT PRIMARY KEY, slot INTEGER, block_time TEXT);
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
      CREATE INDEX IF NOT EXISTS ev_kind_slab ON lean_events (kind, slab_address, slot DESC);
      CREATE INDEX IF NOT EXISTS trades_trader_slab ON trades (trader, slab_address, created_at DESC, tx_signature DESC, leg_index DESC);
      CREATE INDEX IF NOT EXISTS ev_open_owner ON lean_events (actor, subject) WHERE kind='portfolio_open';
      CREATE INDEX IF NOT EXISTS ev_open_pfl ON lean_events (subject, slot, signature) WHERE kind='portfolio_open';
      CREATE INDEX IF NOT EXISTS ev_leg_moves ON lean_events (subject) WHERE kind IN ('dead_leg_cleared','resolved_claim','rc_split','rc_drain');
      CREATE INDEX IF NOT EXISTS ev_short_owner ON lean_events (json_extract(row,'$.detail.short_owner'), json_extract(row,'$.detail.short_portfolio')) WHERE kind='fill';
      CREATE INDEX IF NOT EXISTS ev_short_pfl ON lean_events (json_extract(row,'$.detail.short_portfolio'), slab_address, slot, subject) WHERE kind='fill';
      CREATE INDEX IF NOT EXISTS ev_lp_pfl ON lean_events (json_extract(row,'$.detail.lp_portfolio'), slab_address, slot) WHERE kind IN ('fill','rc_split','rc_drain');
      CREATE INDEX IF NOT EXISTS ev_takeover_pfl ON lean_events (json_extract(row,'$.detail.takeover_portfolio'), slab_address, slot) WHERE kind='liquidation';
      CREATE INDEX IF NOT EXISTS ev_fill_subject ON lean_events (subject, slab_address) WHERE kind='fill';
      CREATE INDEX IF NOT EXISTS ev_cut ON lean_events (slab_address, slot) WHERE kind='liquidation' AND json_extract(row,'$.detail.mode') IS NOT 'takeover';
      CREATE INDEX IF NOT EXISTS ev_unread_liq ON lean_events (slab_address, slot) WHERE kind='unresolved_fill' AND substr(json_extract(row,'$.detail.op'),1,9)='Liquidate';
      CREATE INDEX IF NOT EXISTS ev_unread_anon ON lean_events (slab_address, slot) WHERE kind='unresolved_fill' AND json_extract(row,'$.detail.portfolios[0]') IS NULL;
      CREATE INDEX IF NOT EXISTS ev_unread_p0 ON lean_events (json_extract(row,'$.detail.portfolios[0]'), slab_address, slot) WHERE kind='unresolved_fill';
      CREATE INDEX IF NOT EXISTS ev_unread_p1 ON lean_events (json_extract(row,'$.detail.portfolios[1]'), slab_address, slot) WHERE kind='unresolved_fill';
      CREATE INDEX IF NOT EXISTS ev_takeover_owner ON lean_events (json_extract(row,'$.detail.takeover_owner')) WHERE kind='liquidation';
      DROP INDEX IF EXISTS trades_trader; DROP INDEX IF EXISTS trades_slab; DROP INDEX IF EXISTS ev_actor; DROP INDEX IF EXISTS ev_slab;`);
    this.db.exec("ANALYZE");
  }
  /** Existing stores: add trades.kind when missing. Nothing else happens at open: a tool or test that opens the DB first must not consume the re-read below. */
  private migrate(): void {
    const cols = (this.db.prepare("PRAGMA table_info(trades)").all() as { name: string }[]).map((c) => c.name);
    if (!cols.includes("kind")) this.db.exec("ALTER TABLE trades ADD COLUMN kind TEXT");
    const m = (this.db.prepare("PRAGMA table_info(markets)").all() as { name: string }[]).map((c) => c.name);
    // who recorded the transaction: code that does not know this column leaves it empty (a rollback, then this version again)
    if (!(this.db.prepare("PRAGMA table_info(seen)").all() as { name: string }[]).some((c) => c.name === "rules")) this.db.exec("ALTER TABLE seen ADD COLUMN rules TEXT");
    if (!m.includes("indexed_at")) this.db.exec("ALTER TABLE markets ADD COLUMN indexed_at INTEGER NOT NULL DEFAULT 0");
  }
  /**
   * Re-read of the transactions decoded before the wind-down close existed (market_winddown / dead_leg_cleared events written without owner and size,
   * unresolved_fill markers written without the portfolios they concern). Called by the SERVICE at start-up, i.e. by the process that runs the new code:
   * drops those event rows and the `seen` marks of their transactions and sets `catchup`, so the next full pass decodes them again (every other writer is idempotent).
   * The persisted flag `winddown_close_v2` is set by finishReread() only after such a pass ran clean to the end, so an interrupted pass repeats at the next start,
   * whichever process opened the DB first. Returns true when a re-read is (still) pending.
   * `liquidation_scope_v3`, the same way: an older decoder dropped the markets of a multi-market Liquidate whose outcome it did not know, and kept one marker of several. Those
   * transactions are decoded again; their rows stay (the writers are idempotent) and the missing markers are added. A new store has nothing to repair.
   * The rows themselves may be wrong too: older code priced matcher trades and sized liquidations from states it had not shown to be theirs, and a row is never rewritten. `exact_after_slot` is the
   * newest slot of the store when this code first opened it: proof.ts trusts no such row up to there. The same when older code wrote to the store in between (`seen.rules`).
   */
  startReread(): boolean {
    const foreign = (this.db.prepare("SELECT MAX(slot) s FROM seen WHERE rules IS NOT ?").get(RULES) as { s: number | null }).s;
    const done = (this.getMeta("liquidation_scope_v3")?.startsWith(RULES) ?? false) && foreign === null;
    if (!done) {
      if (!this.hasHistory()) this.setMeta("liquidation_scope_v3", `${RULES} ${new Date().toISOString()}`);
      else {
        const mine = this.getMeta("exact_after_slot")?.startsWith(RULES) ?? false;
        if (!mine || foreign !== null) this.setMeta("exact_after_slot", `${RULES} ${(this.db.prepare("SELECT MAX(COALESCE((SELECT MAX(slot) FROM seen),0),COALESCE((SELECT MAX(slot) FROM lean_events),0)) s").get() as { s: number }).s}`);
        this.db.prepare("UPDATE seen SET rules=? WHERE rules IS NOT ?").run(RULES, RULES); // the slot covers them now
        this.deleteMeta("liquidation_scope_v3"); // until the re-read is finished
        this.hold("'liquidation','unresolved_fill'");
        this.db.exec("DELETE FROM seen WHERE signature IN (SELECT DISTINCT signature FROM lean_events WHERE kind IN ('liquidation','unresolved_fill'))");
        if (this.getMeta("backfilled") !== null) this.setMeta("catchup", new Date().toISOString());
      }
    }
    if (this.getMeta("winddown_close_v2") !== null) return !done && this.hasHistory();
    this.hold("'dead_leg_cleared','unresolved_fill'");
    const sigs = "SELECT DISTINCT signature FROM lean_events WHERE kind IN ('dead_leg_cleared','market_winddown','unresolved_fill')";
    this.db.exec(`DELETE FROM seen WHERE signature IN (${sigs}); DELETE FROM lean_events WHERE kind IN ('dead_leg_cleared','market_winddown','unresolved_fill') AND inner_index<>${LOST_INNER}`);
    if (this.getMeta("backfilled") !== null) this.setMeta("catchup", new Date().toISOString());
    return true;
  }
  /** remember the transactions of these events: the full pass has to bring every one of them back */
  private hold(kinds: string): void { this.db.exec(`INSERT OR IGNORE INTO reread (signature,slot,block_time) SELECT signature,MIN(slot),MIN(block_time) FROM lean_events WHERE kind IN (${kinds}) AND inner_index<>${LOST_INNER} GROUP BY signature`); }
  /**
   * The full pass after startReread() ended clean: the re-read is done. A transaction it did not bring back (the RPC does not list it any more) gets a marker that names neither market nor portfolio:
   * what it did to whom is not known. markSeen() takes the marker away should the transaction be decoded after all (the listing was only behind).
   */
  finishReread(): void {
    const lost = this.db.prepare(`INSERT OR IGNORE INTO lean_events (signature,ix_index,inner_index,kind,slab_address,slot,block_time,row) SELECT signature,-1,${LOST_INNER},'unresolved_fill',NULL,slot,block_time,
      json_object('signature',signature,'ix_index',-1,'inner_index',${LOST_INNER},'kind','unresolved_fill','slab_address',NULL,'actor',NULL,'subject',NULL,'amount',NULL,'detail',json_object('op','Liquidate','reason','the RPC does not list this transaction any more: it could not be decoded again'),'slot',slot,'block_time',block_time)
      FROM reread WHERE signature NOT IN (SELECT signature FROM seen)`).run();
    if (Number(lost.changes) > 0) this.version++;
    this.db.exec("DELETE FROM reread");
    if (this.getMeta("winddown_close_v2") === null) this.setMeta("winddown_close_v2", new Date().toISOString());
    if (!this.getMeta("liquidation_scope_v3")?.startsWith(RULES)) this.setMeta("liquidation_scope_v3", `${RULES} ${new Date().toISOString()}`);
  }
  /** up to this slot matcher fills and liquidations may have been recorded by older rules (see startReread); -1 = none */
  exactAfter(): number { return Number(this.getMeta("exact_after_slot")?.slice(RULES.length) ?? -1); }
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
    const liquidated = q("SELECT 1 FROM lean_events WHERE kind='liquidation' AND slab_address=? AND slot<=? LIMIT 1");
    // a Liquidate the decoder could not resolve (live: always) on this market, or with the market not known; any other unresolved fill that names this portfolio, or names none
    const unresolvedFill = q("SELECT 1 FROM lean_events WHERE kind='unresolved_fill' AND slot<=? AND (slab_address IS NULL OR slab_address=?) AND (json_extract(row,'$.detail.op') LIKE 'Liquidate%' OR json_extract(row,'$.detail.portfolios') IS NULL OR EXISTS (SELECT 1 FROM json_each(json_extract(row,'$.detail.portfolios')) WHERE value=?)) LIMIT 1");
    // an RC Split / Drain moved up to 4 atoms of this portfolio's leg through a Core Trade that has no fill row
    const rcMoved = q("SELECT 1 FROM lean_events WHERE kind IN ('rc_split','rc_drain') AND slab_address=? AND slot<=? AND (subject=? OR json_extract(row,'$.detail.lp_portfolio')=?) LIMIT 1");
    // the portfolio was the short side of a bilateral fill (the row is the long side's) or the LP side of a matcher / RC fill: its leg changed with no row of its own
    const otherSide = q("SELECT 1 FROM lean_events WHERE kind='fill' AND slab_address=? AND slot<=? AND ((json_extract(row,'$.detail.short_portfolio')=? AND json_extract(row,'$.detail.via') IS NULL) OR json_extract(row,'$.detail.lp_portfolio')=?) LIMIT 1");
    const lastClear = q("SELECT MAX(slot) s FROM lean_events WHERE kind='dead_leg_cleared' AND subject=? AND slab_address=? AND slot<=? AND signature<>?");
    const sameSlot = q("SELECT 1 FROM lean_events WHERE kind='fill' AND subject=? AND slab_address=? AND slot=? LIMIT 1");
    const oldFill = q("SELECT 1 FROM lean_events WHERE kind='fill' AND subject=? AND slab_address=? AND slot<=? AND json_extract(row,'$.detail.matcher_ctx') IS NOT NULL LIMIT 1");
    const fillEvents = q("SELECT COUNT(*) c FROM lean_events WHERE kind='fill' AND subject=? AND slab_address=? AND slot>? AND slot<?");
    const fills = q("SELECT t.side side, t.size size FROM lean_events e JOIN trades t ON t.tx_signature=e.signature AND t.slab_address=e.slab_address AND t.leg_index=json_extract(e.row,'$.detail.fill_ordinal') WHERE e.kind='fill' AND e.subject=? AND e.slab_address=? AND e.slot>? AND e.slot<? AND t.is_liquidation=0 AND t.kind IS NULL AND t.size IS NOT NULL");
    // the stack's own accounts, from what was recorded under its dex (market_created / portfolio_open / vault_init are written only for it): a market, a portfolio, a vault registry, a Launcher record
    const own = q("SELECT 1 FROM lean_events WHERE (kind='market_created' AND slab_address=?1) OR (kind='portfolio_open' AND subject=?1) OR (kind='vault_init' AND subject=?1) OR (kind='market_created' AND json_extract(row,'$.detail.launcher_record')=?1) LIMIT 1");
    const byRecord = q("SELECT slab_address s FROM lean_events WHERE kind='market_created' AND json_extract(row,'$.detail.launcher_record')=? AND slab_address IS NOT NULL LIMIT 1");
    return {
      marketOfLauncherRecord: (r) => (byRecord.get(r) as { s: string } | undefined)?.s ?? null,
      ownsAccount: (k) => !!own.get(k),
      ownerOfPortfolio: (p) => (owner.get(p) as { actor: string } | undefined)?.actor ?? null,
      windDownSlot: (slab) => (wd.get(slab) as { s: number | null } | undefined)?.s ?? null,
      netPosition: (pfl, slab, at) => {
        // the fills are only a position when they are all of it: history read from the start (a full backfill, nothing given up on), nothing that moved this portfolio without a row
        if (this.getMeta("backfilled") === null || this.skipped() > 0) return null;
        if (this.readBefore && !this.readBefore(at.slot, at.signature)) return null; // a transaction that names no dex can be shown by another source before the Dex's own listing reaches its slot
        if (liquidated.get(slab, at.slot) || unresolvedFill.get(at.slot, slab, pfl) || rcMoved.get(slab, at.slot, pfl, pfl) || otherSide.get(slab, at.slot, pfl, pfl)) return null;
        if (oldFill.get(pfl, slab, this.exactAfter())) return null; // its size may be wrong
        const c = (lastClear.get(pfl, slab, at.slot, at.signature) as { s: number | null }).s ?? -1;
        if (sameSlot.get(pfl, slab, at.slot) || (c >= 0 && sameSlot.get(pfl, slab, c))) return null; // order inside a slot is not recorded
        const rows = fills.all(pfl, slab, c, at.slot) as { side: string; size: string }[];
        if (rows.length !== (fillEvents.get(pfl, slab, c, at.slot) as { c: number }).c) return null; // a fill event without its trade row
        let n = 0n;
        for (const f of rows) n += f.side === "long" ? BigInt(f.size) : f.side === "short" ? -BigInt(f.size) : 0n;
        return n;
      },
    };
  }
  /** any recorded work at all (a fresh file has none): the cluster binding of the service uses it for stores made before the binding existed */
  hasHistory(): boolean { return ["seen", "trades", "markets", "lean_events"].some((t) => !!this.db.prepare(`SELECT 1 FROM ${t} LIMIT 1`).get()); }
  seen(sig: string): boolean { return !!this.st("SELECT 1 FROM seen WHERE signature=?").get(sig); }
  /** the slot in which this portfolio was opened; null = not recorded */
  openedAt(portfolio: string): number | null { return (this.st("SELECT MIN(slot) s FROM lean_events INDEXED BY ev_open_pfl WHERE kind='portfolio_open' AND subject=?").get(portfolio) as { s: number | null }).s; }
  /** set by the indexing loop: is everything that names the Dex up to `slot`, apart from this transaction, listed and read? */
  readBefore: ((slot: number, signature: string) => boolean) | null = null;
  /** read before, or listed before (missing, or waiting to be decoded again) */
  known(sig: string): boolean { return this.seen(sig) || !!this.st("SELECT 1 FROM unread WHERE signature=?1 UNION ALL SELECT 1 FROM reread WHERE signature=?1").get(sig); }
  markSeen(sig: string, slot: number): void {
    this.st("INSERT OR IGNORE INTO seen (signature, slot, rules) VALUES (?,?,?)").run(sig, slot, RULES);
    if (slot > 0 && Number(this.st(`DELETE FROM lean_events WHERE signature=? AND ix_index=-1 AND inner_index=${LOST_INNER}`).run(sig).changes) > 0) this.version++;
  }
  /** transactions that are known to exist and could not be read yet: kept over a restart, so that the process that comes back knows what it is missing */
  unread(): { signature: string; slot: number }[] { return this.st("SELECT signature, slot FROM unread").all() as { signature: string; slot: number }[]; }
  /** in one database transaction: the slot up to which the Dex's listing was whole, and what in it is not read */
  saveProgress(listedTo: number, unread: readonly { signature: string; slot: number }[]): void {
    this.db.exec("SAVEPOINT progress");
    try {
      if (listedTo > this.listedTo()) this.st("INSERT INTO listed (one, slot) VALUES (1, ?) ON CONFLICT(one) DO UPDATE SET slot=excluded.slot").run(listedTo);
      this.db.exec("DELETE FROM unread"); for (const u of unread) this.st("INSERT INTO unread (signature, slot) VALUES (?,?)").run(u.signature, u.slot);
      this.db.exec("RELEASE progress");
    } catch (e) { this.db.exec("ROLLBACK TO progress; RELEASE progress"); throw e; }
  }
  /** everything that names the Dex up to this slot was listed at some time; -1 = never */
  listedTo(): number { return (this.st("SELECT slot FROM listed").get() as { slot: number } | undefined)?.slot ?? -1; }
  /** the RPC does not list the transactions after `after` any more: whatever they did, to whomever, is not known. A marker without market and portfolio, like the ones of finishReread(). */
  markGap(after: number, before: number): void {
    const signature = `gap:${after}-${before}`, detail = { op: "Liquidate", reason: `the RPC does not list the transactions between slot ${after} and slot ${before} any more` }, at = new Date().toISOString();
    const row = { signature, ix_index: -1, inner_index: LOST_INNER, kind: "unresolved_fill", slab_address: null, actor: null, subject: null, amount: null, detail, slot: after + 1, block_time: at };
    if (Number(this.st("INSERT OR IGNORE INTO lean_events (signature,ix_index,inner_index,kind,slab_address,slot,block_time,row) VALUES (?,-1,?,'unresolved_fill',NULL,?,?,?)").run(signature, LOST_INNER, after + 1, at, JSON.stringify(row)).changes) > 0) this.version++;
  }
  /** the newest slot of a recorded transaction; -1 = none */
  newestSeen(): number { return (this.st("SELECT MAX(slot) s FROM seen").get() as { s: number | null }).s ?? -1; }
  /** did this transaction leave an event of something that moves positions, or may have? */
  moved(sig: string): boolean { return !!this.st("SELECT 1 FROM lean_events WHERE signature=? AND kind IN ('fill','liquidation','dead_leg_cleared','resolved_claim','rc_split','rc_drain','unresolved_fill') LIMIT 1").get(sig); }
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
    const insL = this.st("INSERT OR IGNORE INTO lp_vault_events (signature, ix_index, row) VALUES (?,?,?)");
    const bump = <T extends number>(n: T): T => { if (n > 0) this.version++; return n; };
    const json = (o: unknown) => JSON.stringify(o, (_k, v) => (typeof v === "bigint" ? v.toString() : v));
    return {
      positionContext: this.positionContext(),
      transaction: (fn) => this.transaction(fn),
      insertMarketRow: async (row: IndexerMarketRow) => { const r = insM.run(row.slab_address, row.status, json(row), Date.now()); return bump(Number(r.changes)) ? "inserted" : "exists"; },
      setMarketStatus: async (slab, status) => bump(Number(updM.run(status, status, slab).changes)) > 0,
      insertTradeRows: async (rows: IndexerTradeRow[]) => rows.filter((t) => bump(Number(insT.run(t.tx_signature ?? "", t.leg_index, t.slab_address, t.trader, t.side, t.size === null ? null : String(t.size), t.price, t.fee, t.is_liquidation ? 1 : 0, t.created_at ?? null, t.kind ?? null, json(t)).changes)) > 0),
      insertLeanEvents: async (rows: readonly LeanEventRow[]) => { let n = 0; for (const e of rows) n += Number(insE.run(e.signature, e.ix_index, e.inner_index, e.kind, e.slab_address, e.actor, e.subject, e.amount, e.slot, e.block_time, json(e)).changes); return bump(n); },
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
