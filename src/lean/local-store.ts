/**
 * Local (SQLite, node:sqlite) implementation of the Lean recorder writers + the read side of the history API.
 * For a self-hosted devnet indexer that has no Supabase: the same rows the Supabase writers get, idempotent on
 * keys: trades (tx_signature, leg_index, slab_address); markets slab_address; events (signature, ix_index, inner_index, kind); lp events (signature, ix_index).
 * Rows are stored as JSON next to the columns the API filters on; nothing is recomputed here (accounting lives in decode.ts).
 */
import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { DatabaseSync } from "node:sqlite";
import type { IndexerMarketRow } from "../db/insertMarketRow.js";
import type { IndexerTradeRow } from "../db/insertTradeRow.js";
import type { LeanEventRow, PositionContext } from "./types.js";
import type { SeatOwner } from "./seats.js";
import { WIND_DOWN_LEG_BASE } from "./decode.js";
import type { LeanRecorderDeps } from "../services/leanRecorder.js";
import type { LpVaultEvent } from "../lpVault/decoder.js";

/** Who writes the rows: in every file from its making on (meta `decoder`, its first row). To be changed with everything that changes what a row says or how it is stored: a file is written by one decoder only. */
export const DECODER = "2";

/** an event as far as it says which clears are worked out with it (`row`: its stored JSON) */
type Input = { signature: string; ix_index: number; inner_index: number; kind: string; slot: number; subject: string | null; slab_address: string | null; actor: string | null; row: string };
type Clear = { signature: string; subject: string | null; slab_address: string | null; slot: number };
const INPUT = "signature, ix_index, inner_index, kind, slot, subject, slab_address, actor, row";
const detailOf = (e: Input) => ((JSON.parse(e.row) as { detail?: Record<string, unknown> }).detail ?? {}) as { by_trade?: boolean; op?: string; portfolios?: string[]; short_portfolio?: string; lp_portfolio?: string; other_portfolio?: string; via?: string };
const keyOf = (e: { signature: string; ix_index: number; inner_index: number; kind: string }) => `${e.signature} ${e.ix_index} ${e.inner_index} ${e.kind}`;
/** what a clear reads of `e`: an event written anew with the same of this changes no clear */
function reads(e: Input): string {
  const d = detailOf(e);
  return JSON.stringify([e.kind, e.slot, e.subject, e.slab_address, e.kind === "portfolio_open" ? e.actor : null, d.by_trade ?? null, d.op ?? null, d.portfolios ?? null, d.short_portfolio ?? null, d.lp_portfolio ?? null, d.other_portfolio ?? null, d.via ?? null]);
}
/** does a clear of `c` read `e`? The same questions as `netPosition`, `ownerOfPortfolio` and `windDownSlot` ask: some count for every portfolio of a market, the others for the portfolios they name */
function readBy(e: Input, c: Clear): boolean {
  if (e.slab_address !== null && e.slab_address !== c.slab_address) return false;
  const d = detailOf(e);
  if (e.kind === "market_winddown" || (e.kind === "liquidation" && !d.by_trade) || (e.kind === "unresolved_fill" && (!d.portfolios || String(d.op).startsWith("Liquidate")))) return true;
  return [e.subject, d.short_portfolio, d.lp_portfolio, d.other_portfolio, ...(d.portfolios ?? [])].includes(c.subject ?? undefined);
}
/** the kinds of event that `netPosition`, `ownerOfPortfolio` and `windDownSlot` read */
const FEEDS_CLEARS = "'portfolio_open','fill','market_winddown','liquidation','unresolved_fill','dead_leg_cleared','rc_split','rc_drain'";
/** the highest row number that `t` has given out: what is there, or what was removed (meta `last:`, kept by the triggers) */
const lastNumber = (t: "trades" | "markets") => `max(IFNULL((SELECT max(rowid) FROM ${t}),0), IFNULL((SELECT CAST(v AS INTEGER) FROM meta WHERE k='last:${t}'),0))`;

/**
 * The file to open for `--db`. One rule: it carries this decoder's mark, or nothing at all lies at the path (no file, -wal, -journal, -shm or link), and then it is made. Everything else is refused, untouched.
 * All of it happens in a folder of its own beside the path. A new file is made there whole and put in place by a link, which never replaces anything. A file that is there gets a second name there, and copies of its -wal and -journal:
 * SQLite reads it read-only as it would open it, also half written by a kill, and what it makes or clears away is there.
 * Somebody can write into the file meanwhile, and then the copies do not fit together. So "give a new path" is said only when two looks have failed at the same bytes, and nobody held the file or wrote into it from the start of the first to the end of the second;
 * is it held, or does it go on changing, for 3 seconds, then another process is using it.
 */
export function ownFile(given: string): string {
  for (let was = "", end = Date.now() + 3000; ; Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 50)) {
    let why = "it does not carry this version's mark", folder = "", now = "", locked = false, stamp = () => "";
    try {
      const at = path.join(fs.realpathSync.native(path.dirname(given)), path.basename(given)), lies = (f: string) => fs.lstatSync(f, { throwIfNoEntry: false }) !== undefined;
      const file = lies(at) ? fs.realpathSync.native(at) : at, isNew = !["", "-wal", "-journal", "-shm"].some((e) => lies(at + e));
      folder = fs.mkdtempSync(`${file}.look-`); const here = path.join(folder, "db");
      if (isNew) { new LocalLeanStore(`${here}.new`, true).db.close(); try { fs.linkSync(`${here}.new`, at); } catch (e) { if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e; } } // there now: another start was first
      if (fs.statSync(file).isFile()) {
        now = (stamp = () => { try { return ["", "-wal", "-journal"].map((e) => fs.statSync(file + e, { bigint: true, throwIfNoEntry: false })?.mtimeNs).join(); } catch (e) { return String(e); } })();
        fs.linkSync(file, here); for (const e of ["-wal", "-journal"]) if (lies(file + e)) copy(file + e, here + e);
        const db = new DatabaseSync(here, { readOnly: true });
        try { if (db.prepare("SELECT v FROM meta WHERE k='decoder'").get()?.v === DECODER) return file; } finally { db.close(); }
      }
    } catch (e) { why = (e as Error).message; locked = ((e as { errcode?: number }).errcode! & 255) === 5; } finally { if (folder) fs.rmSync(folder, { recursive: true, force: true }); }
    const no = (then: string) => new Error(`refusing the --db file, nothing was touched (${why}: ${given}): ${then}`);
    const still = !locked && stamp() === now;
    if (still && now === was) throw no("give a new path, the history is read again from the chain");
    if (Date.now() > end && !(still && !was)) throw no("another process is using it, try again"); // the first look at a file at rest: one more, however long it took
    was = still ? now : "";
  }
}
/** Reads to the end that the file has then. fs.copyFileSync never comes back when somebody cuts the file meanwhile. */
function copy(from: string, to: string): void {
  if (!fs.statSync(from).isFile()) throw new Error(`${path.basename(from)} is no file`);
  const a = fs.openSync(from, "r"), b = fs.openSync(to, "w"), part = Buffer.allocUnsafe(1 << 20);
  try { for (let left = fs.fstatSync(a).size, n; left > 0 && (n = fs.readSync(a, part, 0, Math.min(left, part.length), null)) > 0; left -= n) fs.writeSync(b, part, 0, n); } finally { fs.closeSync(a); fs.closeSync(b); }
}

export class LocalLeanStore {
  readonly db: DatabaseSync;
  constructor(given: string, making = false) {
    this.db = new DatabaseSync(making || given === ":memory:" ? given : ownFile(given));
    this.db.exec(`PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; BEGIN IMMEDIATE;
      CREATE TABLE IF NOT EXISTS trades (tx_signature TEXT NOT NULL, leg_index INTEGER NOT NULL, slab_address TEXT NOT NULL, trader TEXT NOT NULL, side TEXT, size TEXT, price REAL, fee REAL, is_liquidation INTEGER NOT NULL DEFAULT 0, created_at TEXT, kind TEXT, row TEXT NOT NULL, PRIMARY KEY (tx_signature, leg_index, slab_address));
      CREATE TABLE IF NOT EXISTS markets (slab_address TEXT PRIMARY KEY, status TEXT NOT NULL, row TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS lean_events (signature TEXT NOT NULL, ix_index INTEGER NOT NULL, inner_index INTEGER NOT NULL, kind TEXT NOT NULL, slab_address TEXT, actor TEXT, subject TEXT, amount TEXT, slot INTEGER, block_time TEXT, row TEXT NOT NULL, PRIMARY KEY (signature, ix_index, inner_index, kind));
      CREATE TABLE IF NOT EXISTS lp_vault_events (signature TEXT NOT NULL, ix_index INTEGER NOT NULL, row TEXT NOT NULL, PRIMARY KEY (signature, ix_index));
      CREATE TABLE IF NOT EXISTS seen (signature TEXT PRIMARY KEY, slot INTEGER);
      CREATE TABLE IF NOT EXISTS seats (seat TEXT PRIMARY KEY, wallet TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
      INSERT OR IGNORE INTO meta (k,v) VALUES ('decoder','${DECODER}');
      ${(["trades", "markets"] as const).map((t) => `CREATE TRIGGER IF NOT EXISTS ${t}_removed AFTER DELETE ON ${t} BEGIN INSERT INTO meta (k,v) VALUES ('last:${t}', OLD.rowid) ON CONFLICT(k) DO UPDATE SET v=max(CAST(v AS INTEGER), OLD.rowid); END;`).join(" ")} COMMIT;`); // the tables and the mark at once: a kill leaves a file with both or with neither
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
   * drops the wind-down event rows and the `seen` marks of their transactions and sets `catchup`, so the next full pass decodes them again (every other writer is idempotent).
   * The persisted flag `winddown_close_v2` is set by finishReread() only after such a pass ran clean to the end, so an interrupted pass repeats at the next start,
   * whichever process opened the DB first. Returns true when a re-read is (still) pending.
   */
  startReread(): boolean {
    if (this.getMeta("winddown_close_v2") !== null) return false;
    const sigs = "SELECT DISTINCT signature FROM lean_events WHERE kind IN ('dead_leg_cleared','market_winddown','unresolved_fill')";
    this.unsee(`signature IN (${sigs})`);
    this.db.exec("INSERT OR REPLACE INTO meta (k,v) SELECT 'units:' || signature || ':' || subject || ':' || slab_address, json_extract(row,'$.detail.units') FROM lean_events WHERE kind='dead_leg_cleared' AND json_extract(row,'$.detail.units') IS NOT NULL"); // the next reading can come without the log
    this.db.exec(`DELETE FROM lean_events WHERE kind IN ('dead_leg_cleared','market_winddown')`); // what is told as unknown stays until its transaction is read (forgetTold)
    if (this.getMeta("backfilled") !== null) this.catchUp();
    return true;
  }
  /**
   * Re-read of the RiskController FastFills recorded as `unresolved_fill` + a false `rc_drain`, or without their order number: drops every row and the `seen` mark of those
   * transactions, the `seen` marks of the ones that opened their portfolios (they name the seats' wallets), and sets `catchup`, so the next full pass decodes them again, oldest first.
   * The same for the closes that sent their Core Trade under op 16, 22 or 23. Rows of Core Op 12 in them are written anew then (`forgetCloses`); all others stay, and those under a seat are renamed to its wallet.
   * Called by the service at start-up. It needs no flag: what is decoded now does not match any more. Returns the number of transactions.
   */
  rereadFastFills(): number {
    const old = `SELECT signature s, row FROM lean_events WHERE (kind='unresolved_fill' AND json_extract(row,'$.detail.reason') LIKE 'Core Trade under RiskController op 14 %') OR (kind='unresolved_fill' AND (${[16, 22, 23].map((op) => `json_extract(row,'$.detail.reason') LIKE 'Core Trade under RiskController op ${op} %'`).join(" OR ")})) OR (kind='fill' AND json_extract(row,'$.detail.via')='FastFill' AND json_extract(row,'$.detail.order_number') IS NULL)`;
    this.db.exec(`BEGIN IMMEDIATE; CREATE TEMP TABLE reread AS SELECT DISTINCT s FROM (${old});
      CREATE TEMP TABLE reread_pfl AS SELECT DISTINCT p.value p FROM (${old}) o, json_each(json_array(json_extract(o.row,'$.detail.portfolios[0]'), json_extract(o.row,'$.detail.portfolios[1]'), json_extract(o.row,'$.detail.taker_portfolio'))) p WHERE p.value IS NOT NULL;`);
    try {
      const n = (this.db.prepare("SELECT COUNT(*) c FROM reread").get() as { c: number }).c;
      if (n) {
        this.unsee("signature IN (SELECT s FROM reread) OR signature IN (SELECT signature FROM lean_events WHERE kind='portfolio_open' AND subject IN (SELECT p FROM reread_pfl))");
        this.db.exec(`DELETE FROM trades WHERE is_liquidation=0 AND tx_signature IN (SELECT s FROM reread); DELETE FROM lean_events WHERE kind<>'liquidation' AND signature IN (SELECT s FROM reread);`);
        if (this.getMeta("backfilled") !== null) this.catchUp();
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
  /** an opening of this portfolio by another owner came onto the record late (the node's list had left it out): whose dead legs were cleared from there on is not known any more (PositionContext.ownerOfPortfolio) */
  private reopened(portfolio: string, slot: number): void {
    // of those clears, the ones with two owners up to their own slot, as ownerOfPortfolio counts them
    const clears = "kind='dead_leg_cleared' AND subject=? AND slot>=? AND (SELECT COUNT(DISTINCT o.actor) FROM lean_events o WHERE o.kind='portfolio_open' AND o.subject=lean_events.subject AND o.slot<=lean_events.slot) > 1";
    this.st(`DELETE FROM trades WHERE kind='wind_down_close' AND (tx_signature, leg_index) IN (SELECT signature, COALESCE(json_extract(row,'$.detail.leg_index'), ${WIND_DOWN_LEG_BASE} + ix_index) FROM lean_events WHERE ${clears})`).run(portfolio, slot);
    this.st(`UPDATE lean_events SET actor=NULL, row=json_set(row,'$.actor',NULL) WHERE ${clears}`).run(portfolio, slot);
  }
  /** Marks a catch-up as begun. The word before the time says that `listed:` and `unread` tell how far back it must read; a version without them writes the time alone. */
  catchUp(): void { this.setMeta("catchup", `marks ${new Date().toISOString()}`); }
  /** Drops `seen` marks, so that their transactions are read again: `unread` is the oldest of them, and every source is listed back to there (live.ts) until a full pass ended clean. Returns their number. */
  private unsee(where: string, ...args: (string | number | null)[]): number {
    const { n, s } = this.st(`SELECT COUNT(*) n, MIN(slot) s FROM seen WHERE ${where}`).get(...args) as { n: number; s: number };
    if (!n) return 0;
    const had = this.getMeta("unread");
    this.setMeta("unread", String(had === null ? s : Math.min(s, Number(had))));
    this.st(`INSERT OR REPLACE INTO meta (k,v) SELECT 'was:' || signature, slot FROM seen WHERE (${where}) AND slot>0`).run(...args);
    this.st(`DELETE FROM seen WHERE ${where}`).run(...args);
    return n;
  }
  /** events deleted to be written anew by the reading at hand (forgetCloses, forgetTold): held against what that reading writes (insertLeanEvents) */
  private readonly forgotten = new Map<string, Input>();
  /** the clears from slot `from` on that read `e` are read again; `by` brought it */
  private wakeReaders(e: Input, from: number, by: string): void {
    const d = detailOf(e);
    for (const c of this.st("SELECT signature, subject, slab_address, slot FROM lean_events WHERE kind='dead_leg_cleared' AND slot>=? AND signature<>?").all(from, by) as Clear[]) {
      if (!readBy(e, c)) continue;
      // netPosition reads a portfolio's own fills, and its clears, only from its last clear before this one on
      if ((e.kind === "dead_leg_cleared" || e.kind === "fill") && ![d.short_portfolio, d.lp_portfolio, d.other_portfolio].includes(c.subject ?? undefined)
        && e.slot < ((this.st("SELECT MAX(slot) s FROM lean_events WHERE kind='dead_leg_cleared' AND subject=? AND slab_address=? AND slot<=? AND signature<>?").get(c.subject, c.slab_address, c.slot, c.signature) as { s: number | null }).s ?? -1)) continue;
      if (this.unsee("signature=?", c.signature)) this.setMeta("named", by);
    }
  }
  /** those let go while they were only to be read again (live.ts, fetchFailed) */
  owed(): string[] { return (this.st("SELECT substr(k,6) s FROM meta WHERE k LIKE 'owed:%'").all() as { s: string }[]).map((r) => r.s); }
  /** Unsees an owed transaction, also when it is unseen already (a listing left it out last time). `unread` goes back to the slot that what is on record of it tells, so that the catch-up reads to there and not from the start. */
  readAgain(sig: string): void {
    const { s } = this.st("SELECT MIN(slot) s FROM lean_events WHERE signature=?").get(sig) as { s: number | null };
    const had = this.getMeta("unread");
    if (s !== null) this.setMeta("unread", String(had === null ? s : Math.min(s, Number(had))));
    this.st("DELETE FROM seen WHERE signature=?").run(sig);
    this.setMeta("named", sig);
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
    const owners = this.st("SELECT DISTINCT actor FROM lean_events WHERE kind='portfolio_open' AND subject=? AND slot<=? LIMIT 2");
    // from the row, or from what is told while the wallet is not known. A row with a side or a price is no close of a broke seat
    const clearedUnits = this.st("SELECT COALESCE((SELECT json_extract(row,'$.detail.units') FROM lean_events WHERE signature=?1 AND kind='dead_leg_cleared' AND subject=?2 AND slab_address=?3), (SELECT v FROM meta WHERE k='units:' || ?1 || ':' || ?2 || ':' || ?3)) u");
    const closeSize = this.st("SELECT size FROM trades WHERE tx_signature=?1 AND leg_index=?2 AND slab_address=?3 AND side IS NULL AND price IS NULL UNION ALL SELECT json_extract(row,'$.detail.proven.size') FROM lean_events WHERE signature=?1 AND kind='unresolved_fill' AND slab_address=?3 AND json_extract(row,'$.detail.proven.leg_index')=?2");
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
    // history read from the start (a full backfill, nothing given up on)
    const whole = () => this.getMeta("backfilled") !== null && this.skipped() === 0;
    return {
      marketOfLauncherRecord: (r) => (byRecord.get(r) as { s: string } | undefined)?.s ?? null,
      ownsAccount: (k) => !!own.get(k),
      ownerOfPortfolio: (p, slot) => { const o = whole() ? (owners.all(p, slot) as { actor: string | null }[]) : []; return o.length === 1 ? o[0].actor : null; },
      closeSize: (sig, leg, slab) => (closeSize.get(sig, leg, slab) as { size: string | null } | undefined)?.size ?? null,
      clearedUnits: (sig, pfl, slab) => (clearedUnits.get(sig, pfl, slab) as { u: string | null } | undefined)?.u ?? null,
      windDownSlot: (slab) => (wd.get(slab) as { s: number | null } | undefined)?.s ?? null,
      netPosition: (pfl, slab, at) => {
        // the fills are only a position when they are all of it: the whole history, nothing that moved this portfolio without a row
        if (!whole()) return null;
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
    };
  }
  /** any recorded work at all (a fresh file has none): the cluster binding of the service uses it for stores made before the binding existed */
  hasHistory(): boolean { return ["seen", "trades", "markets", "lean_events"].some((t) => !!this.db.prepare(`SELECT 1 FROM ${t} LIMIT 1`).get()); }
  /** the slot at which a pass had read this signature when its mark was taken to read it again (meta `was:`); null = no pass ever did, or its mark stands */
  readAt(sig: string): number | null { const v = this.getMeta(`was:${sig}`); return v === null ? null : Number(v); }
  seen(sig: string): boolean { return !!this.st("SELECT 1 FROM seen WHERE signature=?").get(sig); }
  /** the slots that the rows of this signature carry; none = no row */
  rowSlots(sig: string): number[] { return (this.st("SELECT slot FROM lean_events WHERE signature=?1 UNION SELECT json_extract(row,'$.slot') FROM lp_vault_events WHERE signature=?1").all(sig) as { slot: number | null }[]).flatMap((r) => (r.slot === null ? [] : [r.slot])); }
  /** the block time (unix ms) of the newest dated row of this signature, event or vault row; null = none is dated */
  rowTime(sig: string): number | null { const t = (this.st("SELECT MAX(t) t FROM (SELECT CAST(strftime('%s', block_time) AS INTEGER) t FROM lean_events WHERE signature=?1 UNION ALL SELECT json_extract(row,'$.blockTime') FROM lp_vault_events WHERE signature=?1)").get(sig) as { t: number | null }).t; return t === null ? null : t * 1000; }
  /** the row number up to which the stream of `t` has been: a number is given once, also when its row is removed */
  lastNumber(t: "trades" | "markets"): number { return Number((this.st(`SELECT ${lastNumber(t)} m`).get() as { m: number }).m); }
  seenSlot(sig: string): number | null { const r = this.st("SELECT slot FROM seen WHERE signature=?").get(sig) as { slot: number } | undefined; return r ? r.slot : null; }
  /** the known signatures after `slot` that are not in `listed` (slot 0: given up on, or found aside of the sources) */
  unlistedRows(listed: ReadonlyMap<string, unknown>, slot: number): { signature: string; slot: number }[] {
    const out: { signature: string; slot: number }[] = [];
    for (const r of this.st("SELECT signature, slot FROM seen WHERE slot>?").iterate(Math.max(slot, 0)) as Iterable<{ signature: string; slot: number }>) if (!listed.has(r.signature)) out.push(r);
    return out;
  }
  /** how many of the known signatures after `slot` are not in `listed` */
  unlisted(listed: ReadonlyMap<string, unknown>, slot: number): number { return this.unlistedRows(listed, slot).length; }
  /** Purge every row written by a dropped-block transaction (fork past confirmed). */
  dropTransaction(sig: string): number {
    const own = !this.db.isTransaction;
    if (own) this.db.exec("BEGIN IMMEDIATE");
    try {
      const created = (this.st("SELECT DISTINCT slab_address s FROM lean_events WHERE signature=? AND kind='market_created' AND slab_address IS NOT NULL").all(sig) as { s: string }[]).map((r) => r.s);
      const statused = (this.st("SELECT DISTINCT slab_address s FROM lean_events WHERE signature=? AND kind IN ('market_activated','market_unverified') AND slab_address IS NOT NULL").all(sig) as { s: string }[]).map((r) => r.s);
      const fed = this.st(`SELECT ${INPUT} FROM lean_events WHERE signature=? AND kind IN (${FEEDS_CLEARS})`).all(sig) as Input[];
      let changed = 0;
      changed += Number(this.st("DELETE FROM trades WHERE tx_signature=?").run(sig).changes);
      changed += Number(this.st("DELETE FROM lean_events WHERE signature=?").run(sig).changes);
      changed += Number(this.st("DELETE FROM lp_vault_events WHERE signature=?").run(sig).changes);
      changed += Number(this.st("DELETE FROM seen WHERE signature=?").run(sig).changes);
      for (const m of created) {
        if (!this.st("SELECT 1 FROM lean_events WHERE kind='market_created' AND slab_address=? LIMIT 1").get(m)) {
          changed += Number(this.st("DELETE FROM markets WHERE slab_address=?").run(m).changes);
        }
      }
      for (const m of statused) {
        if (!this.st("SELECT 1 FROM markets WHERE slab_address=?").get(m)) continue;
        const last = this.st("SELECT kind FROM lean_events WHERE slab_address=? AND kind IN ('market_activated','market_unverified') ORDER BY slot DESC, ix_index DESC, inner_index DESC LIMIT 1").get(m) as { kind: string } | undefined;
        const via = (this.st("SELECT json_extract(row,'$.detail.via') v FROM lean_events WHERE slab_address=? AND kind='market_created' LIMIT 1").get(m) as { v: string | null } | undefined)?.v;
        const st = last ? (last.kind === "market_activated" ? "active" : "unverified") : via === "Launcher" ? "unverified" : "active";
        changed += Number(this.st("UPDATE markets SET status=?, row=json_set(row,'$.status',?) WHERE slab_address=?").run(st, st, m).changes);
      }
      // what was worked out with the removed events is worked out again: those clears are unseen, and `named` starts a catch-up (live.ts, readWaiting)
      for (const e of fed) this.wakeReaders(e, e.slot, sig);
      this.deleteMeta(`was:${sig}`);
      if (changed > 0) this.version++;
      if (own) this.db.exec("COMMIT");
      return changed;
    } catch (e) { if (own) { try { this.db.exec("ROLLBACK"); } catch { /* gone */ } } throw e; }
  }
  /** the sources whose listing was taken although it was cut: the history may have a gap (counted in `skipped`) until a full pass ends clean */
  cutListings(): string[] { return (this.st("SELECT k FROM meta WHERE k LIKE 'skipped:listing:%'").all() as { k: string }[]).map((r) => r.k); }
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
    try { this.forgotten.clear(); this.db.exec("BEGIN IMMEDIATE"); const r = await fn(); this.db.exec("COMMIT"); return r; }
    catch (e) { try { this.db.exec("ROLLBACK"); } catch { /* already rolled back */ } throw e; }
    finally { this.depth = 0; }
  }

  deps(): LeanRecorderDeps {
    const insM = this.st(`INSERT OR IGNORE INTO markets (rowid, slab_address, status, row, indexed_at) VALUES (1+${lastNumber("markets")},?,?,?,?)`);
    const updM = this.st("UPDATE markets SET status=?, row=json_set(row,'$.status',?) WHERE slab_address=?");
    const insT = this.st(`INSERT OR IGNORE INTO trades (rowid, tx_signature, leg_index, slab_address, trader, side, size, price, fee, is_liquidation, created_at, kind, row) VALUES (1+${lastNumber("trades")},?,?,?,?,?,?,?,?,?,?,?,?)`);
    const insE = this.st("INSERT OR IGNORE INTO lean_events (signature, ix_index, inner_index, kind, slab_address, actor, subject, amount, slot, block_time, row) VALUES (?,?,?,?,?,?,?,?,?,?,?)");
    const seatOf = this.st("SELECT wallet FROM seats WHERE seat=?"), insS = this.st("INSERT OR IGNORE INTO seats (seat, wallet) VALUES (?,?)"); // a seat has one wallet for good
    const ofCore = "kind='liquidation' AND json_extract(row,'$.detail.by_trade') IS NULL"; // by Core Op 12 (and 15)
    const closesOf = this.st("SELECT rowid r, leg_index, slab_address, created_at, kind FROM trades WHERE tx_signature=? AND leg_index>=1000"), dropT = this.st("DELETE FROM trades WHERE rowid=?"); // below 1000: the rows of Core Trades
    const setT = this.st("UPDATE trades SET trader=?, side=?, size=?, price=?, fee=?, is_liquidation=?, created_at=?, kind=?, row=? WHERE rowid=?");
    timeU = this.st("SELECT MAX(block_time) t FROM lean_events WHERE signature=? AND kind='unresolved_fill'");
    // told because nothing named the wallet of a seat: read again as soon as one is known
    const waiting = "signature IN (SELECT signature FROM lean_events WHERE kind='unresolved_fill' AND instr(json_extract(row,'$.detail.reason'), 'the wallet of seat ' || ? || ' is not known') > 0)";
    // whose dead leg was cleared, and how much, is worked out from what came before: when something that a clear reads comes late, moves or goes, that clear is read again. What a second reading writes anew wakes only later slots: two clears of one slot would wake each other for ever
    const once = new Set(["portfolio_open", "fill", "market_winddown", "rc_split", "rc_drain"]), anew = new Set(["liquidation", "unresolved_fill", "dead_leg_cleared"]);
    const wake = (e: LeanEventRow, row: string): void => {
      const key = keyOf(e), was = this.forgotten.get(key), now: Input = { ...e, row };
      this.forgotten.delete(key);
      if (was && reads(was) === reads(now)) return;
      if (was) this.wakeReaders(was, was.slot, e.signature);
      if (once.has(e.kind) || anew.has(e.kind)) this.wakeReaders(now, e.slot + (once.has(e.kind) ? 0 : 1), e.signature);
    };
    const keep = (where: string, ...args: (string | number)[]): void => { for (const e of this.st(`SELECT ${INPUT} FROM lean_events WHERE ${where}`).all(...args) as Input[]) this.forgotten.set(keyOf(e), e); };
    const DROP_CLOSES = `signature=? AND ((${ofCore}) OR (kind='dead_leg_cleared' AND ?=0))`, DROP_TOLD = "signature=? AND kind='unresolved_fill'";
    const dropE = this.st(`DELETE FROM lean_events WHERE ${DROP_CLOSES}`), dropU = this.st(`DELETE FROM lean_events WHERE ${DROP_TOLD}`);
    const told = new Map<string, string>(); // the block time of what was told, for an answer that has none
    const insL = this.st("INSERT OR IGNORE INTO lp_vault_events (signature, ix_index, row) VALUES (?,?,?)");
    const bump = <T extends number>(n: T): T => { if (n > 0) this.version++; return n; };
    const json = (o: unknown) => JSON.stringify(o, (_k, v) => (typeof v === "bigint" ? v.toString() : v));
    return {
      positionContext: this.positionContext(),
      walletOfSeat: (seat) => (seatOf.get(seat) as { wallet: string } | undefined)?.wallet ?? null,
      rememberSeats: (seats: readonly SeatOwner[]) => { for (const s of seats) if (insS.run(s.seat, s.wallet).changes) { this.nameSeats(s.seat); if (this.unsee(waiting, s.seat)) this.setMeta("named", s.seat); } },
      transaction: (fn) => this.transaction(fn),
      forgetCloses: (sig, now, ahead = false) => {
        for (const o of closesOf.all(sig) as { r: number; leg_index: number; slab_address: string; created_at: string | null; kind: string | null }[]) {
          if (ahead && o.kind === "wind_down_close") continue;
          const t = now.find((x) => x.leg_index === o.leg_index && x.slab_address === o.slab_address);
          if (!t) { bump(Number(dropT.run(o.r).changes)); continue; }
          const at = t.created_at ?? o.created_at ?? undefined; // in place: the row keeps its number, so a client of the stream gets it once
          bump(Number(setT.run(t.trader, t.side, t.size === null ? null : String(t.size), t.price, t.fee, t.is_liquidation ? 1 : 0, at ?? null, t.kind ?? null, json({ ...t, created_at: at }), o.r).changes));
        }
        keep(DROP_CLOSES, sig, ahead ? 1 : 0); dropE.run(sig, ahead ? 1 : 0);
      },
      forgetTold: (sig) => { const t = timeU.get(sig)!.t as string | null; if (t) told.set(sig, t); keep(DROP_TOLD, sig); dropU.run(sig); },
      insertMarketRow: async (row: IndexerMarketRow) => { const r = insM.run(row.slab_address, row.status, json(row), Date.now()); return bump(Number(r.changes)) ? "inserted" : "exists"; },
      setMarketStatus: async (slab, status) => bump(Number(updM.run(status, status, slab).changes)) > 0,
      insertTradeRows: async (rows: IndexerTradeRow[]) => rows.filter((t) => bump(Number(insT.run(t.tx_signature ?? "", t.leg_index, t.slab_address, t.trader, t.side, t.size === null ? null : String(t.size), t.price, t.fee, t.is_liquidation ? 1 : 0, t.created_at ?? null, t.kind ?? null, json(t)).changes)) > 0),
      insertLeanEvents: async (rows: readonly LeanEventRow[]) => { let n = 0; for (const x of rows) { const e = x.block_time === null && x.kind === "unresolved_fill" ? { ...x, block_time: told.get(x.signature) ?? null } : x; const row = json(e); if (insE.run(e.signature, e.ix_index, e.inner_index, e.kind, e.slab_address, e.actor, e.subject, e.amount, e.slot, e.block_time, row).changes) { n++; if (e.kind === "portfolio_open") this.reopened(e.subject!, e.slot); wake(e, row); } } for (const was of this.forgotten.values()) this.wakeReaders(was, was.slot, was.signature); this.forgotten.clear(); told.clear(); return bump(n); },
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
