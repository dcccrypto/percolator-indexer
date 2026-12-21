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

export class LocalLeanStore {
  readonly db: DatabaseSync;
  constructor(path: string) {
    this.db = new DatabaseSync(path);
    this.db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
      CREATE TABLE IF NOT EXISTS trades (tx_signature TEXT NOT NULL, leg_index INTEGER NOT NULL, slab_address TEXT NOT NULL, trader TEXT NOT NULL, side TEXT, size TEXT, price REAL, fee REAL, is_liquidation INTEGER NOT NULL DEFAULT 0, created_at TEXT, kind TEXT, row TEXT NOT NULL, PRIMARY KEY (tx_signature, leg_index, slab_address));
      CREATE INDEX IF NOT EXISTS trades_trader ON trades (trader, created_at);
      CREATE INDEX IF NOT EXISTS trades_slab ON trades (slab_address, created_at);
      CREATE TABLE IF NOT EXISTS markets (slab_address TEXT PRIMARY KEY, status TEXT NOT NULL, row TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS lean_events (signature TEXT NOT NULL, ix_index INTEGER NOT NULL, inner_index INTEGER NOT NULL, kind TEXT NOT NULL, slab_address TEXT, actor TEXT, subject TEXT, amount TEXT, slot INTEGER, block_time TEXT, row TEXT NOT NULL, PRIMARY KEY (signature, ix_index, inner_index, kind));
      CREATE INDEX IF NOT EXISTS ev_actor ON lean_events (actor, slot);
      CREATE INDEX IF NOT EXISTS ev_slab ON lean_events (slab_address, slot);
      CREATE TABLE IF NOT EXISTS lp_vault_events (signature TEXT NOT NULL, ix_index INTEGER NOT NULL, row TEXT NOT NULL, PRIMARY KEY (signature, ix_index));
      CREATE TABLE IF NOT EXISTS seen (signature TEXT PRIMARY KEY, slot INTEGER);
      CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);`);
    this.migrate();
  }
  /** Existing stores: add trades.kind when missing, and (once) schedule the wind-down closes recorded as events only for a re-read. */
  private migrate(): void {
    const cols = (this.db.prepare("PRAGMA table_info(trades)").all() as { name: string }[]).map((c) => c.name);
    if (!cols.includes("kind")) this.db.exec("ALTER TABLE trades ADD COLUMN kind TEXT");
    if (this.getMeta("winddown_close_v1") === null) {
      // transactions that started a wind-down or cleared a leg were decoded before these rows were enriched: drop their two event rows and forget the transaction, so the next (full) pass decodes it again (every other writer is idempotent)
      const sigs = "SELECT DISTINCT signature FROM lean_events WHERE kind IN ('dead_leg_cleared','market_winddown')";
      const r = this.db.prepare(`DELETE FROM seen WHERE signature IN (${sigs})`).run();
      this.db.exec(`DELETE FROM lean_events WHERE kind IN ('dead_leg_cleared','market_winddown')`);
      if (Number(r.changes) > 0 && this.getMeta("backfilled") !== null) this.setMeta("catchup", new Date().toISOString());
      this.setMeta("winddown_close_v1", new Date().toISOString());
    }
  }
  /** Lookups of what this store recorded earlier (see PositionContext). */
  positionContext(): PositionContext {
    const owner = this.db.prepare("SELECT actor FROM lean_events WHERE kind='portfolio_open' AND subject=? AND actor IS NOT NULL ORDER BY slot LIMIT 1");
    const wd = this.db.prepare("SELECT MIN(slot) s FROM lean_events WHERE kind='market_winddown' AND slab_address=?");
    const liq = this.db.prepare("SELECT 1 FROM trades WHERE trader=? AND slab_address=? AND is_liquidation=1 LIMIT 1");
    const fills = this.db.prepare("SELECT side, size FROM trades WHERE trader=? AND slab_address=? AND is_liquidation=0 AND kind IS NULL AND size IS NOT NULL");
    return {
      ownerOfPortfolio: (p) => (owner.get(p) as { actor: string } | undefined)?.actor ?? null,
      windDownSlot: (slab) => (wd.get(slab) as { s: number | null } | undefined)?.s ?? null,
      netPosition: (who, slab) => {
        if (liq.get(who, slab)) return null;
        let n = 0n;
        for (const f of fills.all(who, slab) as { side: string; size: string }[]) n += f.side === "long" ? BigInt(f.size) : f.side === "short" ? -BigInt(f.size) : 0n;
        return n;
      },
    };
  }
  seen(sig: string): boolean { return !!this.db.prepare("SELECT 1 FROM seen WHERE signature=?").get(sig); }
  markSeen(sig: string, slot: number): void { this.db.prepare("INSERT OR IGNORE INTO seen (signature, slot) VALUES (?,?)").run(sig, slot); }
  setMeta(k: string, v: string): void { this.db.prepare("INSERT INTO meta (k,v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v").run(k, v); }
  deleteMeta(k: string): void { this.db.prepare("DELETE FROM meta WHERE k=?").run(k); }
  getMeta(k: string): string | null { return (this.db.prepare("SELECT v FROM meta WHERE k=?").get(k) as { v: string } | undefined)?.v ?? null; }
  skipped(): number { return (this.db.prepare("SELECT COUNT(*) c FROM meta WHERE k LIKE 'skipped:%'").get() as { c: number }).c; }
  counts(): Record<string, number> {
    const n = (t: string) => (this.db.prepare(`SELECT COUNT(*) c FROM ${t}`).get() as { c: number }).c;
    return { trades: n("trades"), markets: n("markets"), events: n("lean_events"), lpVaultEvents: n("lp_vault_events"), transactions: n("seen") };
  }

  deps(): LeanRecorderDeps {
    const insM = this.db.prepare("INSERT OR IGNORE INTO markets (slab_address, status, row) VALUES (?,?,?)");
    const updM = this.db.prepare("UPDATE markets SET status=?, row=json_set(row,'$.status',?) WHERE slab_address=?");
    const insT = this.db.prepare("INSERT OR IGNORE INTO trades (tx_signature, leg_index, slab_address, trader, side, size, price, fee, is_liquidation, created_at, kind, row) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)");
    const insE = this.db.prepare("INSERT OR IGNORE INTO lean_events (signature, ix_index, inner_index, kind, slab_address, actor, subject, amount, slot, block_time, row) VALUES (?,?,?,?,?,?,?,?,?,?,?)");
    const insL = this.db.prepare("INSERT OR IGNORE INTO lp_vault_events (signature, ix_index, row) VALUES (?,?,?)");
    const json = (o: unknown) => JSON.stringify(o, (_k, v) => (typeof v === "bigint" ? v.toString() : v));
    return {
      positionContext: this.positionContext(),
      insertMarketRow: async (row: IndexerMarketRow) => { const r = insM.run(row.slab_address, row.status, json(row)); return Number(r.changes) ? "inserted" : "exists"; },
      setMarketStatus: async (slab, status) => Number(updM.run(status, status, slab).changes) > 0,
      insertTradeRows: async (rows: IndexerTradeRow[]) => rows.filter((t) => Number(insT.run(t.tx_signature ?? "", t.leg_index, t.slab_address, t.trader, t.side, t.size === null ? null : String(t.size), t.price, t.fee, t.is_liquidation ? 1 : 0, t.created_at ?? null, t.kind ?? null, json(t)).changes) > 0),
      insertLeanEvents: async (rows: readonly LeanEventRow[]) => { let n = 0; for (const e of rows) n += Number(insE.run(e.signature, e.ix_index, e.inner_index, e.kind, e.slab_address, e.actor, e.subject, e.amount, e.slot, e.block_time, json(e)).changes); return n; },
      upsertLpVaultEvents: async (_network: string, events: readonly LpVaultEvent[]) => { for (const e of events) insL.run(e.signature, e.ixIndex, json(e)); },
    };
  }

  // ------------------------------------------------------------------ read side (API)
  trades(q: { trader?: string; market?: string; limit: number }): unknown[] {
    const w: string[] = [], a: (string | number)[] = [];
    if (q.trader) { w.push("trader=?"); a.push(q.trader); }
    if (q.market) { w.push("slab_address=?"); a.push(q.market); }
    const rows = this.db.prepare(`SELECT row, kind FROM trades ${w.length ? "WHERE " + w.join(" AND ") : ""} ORDER BY created_at DESC, tx_signature DESC, leg_index DESC LIMIT ?`).all(...a, q.limit) as { row: string; kind: string | null }[];
    return rows.map((r) => ({ ...JSON.parse(r.row), kind: r.kind ?? "trade" })); // additive: `kind` is "trade" for an ordinary fill
  }
  markets(limit: number): unknown[] { return (this.db.prepare("SELECT row, status FROM markets ORDER BY rowid DESC LIMIT ?").all(limit) as { row: string; status: string }[]).map((r) => ({ ...JSON.parse(r.row), status: r.status })); }
  events(q: { actor?: string; market?: string; kind?: string; limit: number }): unknown[] {
    const w: string[] = [], a: (string | number)[] = [];
    if (q.actor) { w.push("(actor=? OR subject=?)"); a.push(q.actor, q.actor); }
    if (q.market) { w.push("slab_address=?"); a.push(q.market); }
    if (q.kind) { w.push("kind=?"); a.push(q.kind); }
    return (this.db.prepare(`SELECT row FROM lean_events ${w.length ? "WHERE " + w.join(" AND ") : ""} ORDER BY slot DESC, ix_index DESC, inner_index DESC LIMIT ?`).all(...a, q.limit) as { row: string }[]).map((r) => JSON.parse(r.row));
  }
}
