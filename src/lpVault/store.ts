/**
 * GH#207 — persistence for LP-vault events and cost-basis positions.
 *
 * Two implementations behind one interface: Supabase (production) and in-memory
 * (tests, and the backfill script's default dry run, which must never write).
 */
import { createLogger } from "@percolatorct/shared";
import type { SupabaseClient } from "@supabase/supabase-js";
import type { LpVaultEvent, LpVaultEventKind } from "./decoder.js";
import { basisKnown, foldPosition, type FoldEvent, type FoldedPosition } from "./position.js";

const logger = createLogger("indexer:lp-vault-store");

export interface PositionRow {
  network: string;
  registry: string;
  user_wallet: string;
  market_slab: string | null;
  lp_mint: string | null;
  lp_shares: string;
  pending_redeem_shares: string;
  cost_basis_atoms: string;
  realized_pnl_atoms: string;
  total_deposited_atoms: string;
  total_redeemed_atoms: string;
  basis_known: boolean;
  inconsistency: string | null;
  transfer_detected_slot: number | null;
  onchain_lp_shares: string | null;
  reconciled_slot: number | null;
  event_count: number;
  updated_slot: number;
}

export interface StoredEvent extends FoldEvent {
  marketSlab: string | null;
  lpMint: string | null;
}

export interface LpVaultStore {
  /** Idempotent on (signature, ix_index). */
  upsertEvents(network: string, events: readonly LpVaultEvent[]): Promise<void>;
  loadEvents(network: string, registry: string, user: string): Promise<StoredEvent[]>;
  loadPosition(network: string, registry: string, user: string): Promise<PositionRow | null>;
  writePosition(row: PositionRow): Promise<void>;
  /** Positions in a registry that may hold shares (indexed or on-chain). */
  listOpenPositions(network: string, registry: string): Promise<PositionRow[]>;
  /**
   * Batched full reconcile (optional; the indexer falls back to the per-vault calls above without it).
   * Open positions of many registries, in as few paged reads as the URL length allows.
   */
  listOpenPositionsMany?(network: string, registries: readonly string[]): Promise<PositionRow[]>;
  /**
   * Full event history of many positions, keyed by `positionKey(registry, user)`, each list in loadEvents order.
   * Throws if any position has MAX_EVENTS or more (loadEvents refuses that fold, so the caller must not fold it either).
   */
  loadEventsMany?(network: string, positions: readonly PositionKeyParts[]): Promise<Map<string, StoredEvent[]>>;
  /** Upsert many position rows as ONE statement: all of them land or none do. */
  writePositions?(rows: readonly PositionRow[]): Promise<void>;
  /**
   * GH#231 — the newest signature already folded for a vault.
   *
   * Durable, so a restart does not re-page the vault's whole history: the fold itself is
   * reproducible from `lp_vault_events`, so the cursor is the only thing a restart loses.
   *
   * It has to be the newest signature *processed*, not the newest one in `lp_vault_events`:
   * a transaction that decodes to no vault events writes no row, so an events-derived
   * watermark would never advance past unrelated traffic that merely names the registry.
   *
   * Best-effort on both sides: the migration is applied by hand (like `skipped_signatures`),
   * so a missing table degrades to the in-memory cursor instead of failing the sync.
   */
  loadCursor(network: string, registry: string): Promise<string | null>;
  saveCursor(network: string, registry: string, signature: string, slot: number): Promise<void>;
}

export interface PositionKeyParts {
  registry: string;
  user_wallet: string;
}

/** Map key of one position within a network (registry and wallet are base58, so "|" cannot occur in either). */
export function positionKey(registry: string, user: string): string {
  return `${registry}|${user}`;
}

export interface Reconciliation {
  /** Held LP (all of the user's token accounts for the mint) + pending redemption shares. */
  onchainShares: bigint;
  contextSlot: number;
}

/**
 * Recompute a position from its full event history and persist it.
 *
 * With `reconcile`, the on-chain claim is compared with the indexed shares:
 * a mismatch records `transfer_detected_slot` (sticky — see basisKnown), and a
 * match at zero on both sides clears it (full exit).
 */
export async function recomputePosition(
  store: LpVaultStore,
  network: string,
  registry: string,
  user: string,
  opts: { marketSlab?: string | null; reconcile?: Reconciliation } = {},
): Promise<PositionRow> {
  const [events, prev] = await Promise.all([
    store.loadEvents(network, registry, user),
    store.loadPosition(network, registry, user),
  ]);
  const row = computePositionRow(network, registry, user, events, prev, opts);
  await store.writePosition(row);
  return row;
}

/**
 * The fold behind recomputePosition, with the event history and the previous row supplied: no I/O.
 * The batched full reconcile reads both for many positions at once and writes the rows in one statement.
 */
export function computePositionRow(
  network: string,
  registry: string,
  user: string,
  events: readonly StoredEvent[],
  prev: PositionRow | null,
  opts: { marketSlab?: string | null; reconcile?: Reconciliation } = {},
): PositionRow {
  const folded: FoldedPosition = foldPosition(events);

  let transferDetectedSlot = prev?.transfer_detected_slot ?? null;
  let onchain = prev?.onchain_lp_shares ?? null;
  let reconciledSlot = prev?.reconciled_slot ?? null;
  if (opts.reconcile) {
    const { onchainShares, contextSlot } = opts.reconcile;
    onchain = onchainShares.toString();
    reconciledSlot = contextSlot;
    if (onchainShares !== folded.lpShares) transferDetectedSlot = contextSlot;
    else if (onchainShares === 0n) transferDetectedSlot = null;
  }

  const marketSlab =
    opts.marketSlab ?? prev?.market_slab ?? events.find((e) => e.marketSlab)?.marketSlab ?? null;
  const lpMint = prev?.lp_mint ?? events.find((e) => e.lpMint)?.lpMint ?? null;

  const row: PositionRow = {
    network,
    registry,
    user_wallet: user,
    market_slab: marketSlab,
    lp_mint: lpMint,
    lp_shares: folded.lpShares.toString(),
    pending_redeem_shares: folded.pendingRedeemShares.toString(),
    cost_basis_atoms: folded.costBasisAtoms.toString(),
    realized_pnl_atoms: folded.realizedPnlAtoms.toString(),
    total_deposited_atoms: folded.totalDepositedAtoms.toString(),
    total_redeemed_atoms: folded.totalRedeemedAtoms.toString(),
    basis_known: basisKnown(folded, transferDetectedSlot),
    inconsistency:
      folded.inconsistency ??
      (transferDetectedSlot !== null && !basisKnown(folded, transferDetectedSlot)
        ? `on-chain LP claim differed from indexed shares at slot ${transferDetectedSlot} (LP transferred outside the vault)`
        : null),
    transfer_detected_slot: transferDetectedSlot,
    onchain_lp_shares: onchain,
    reconciled_slot: reconciledSlot,
    event_count: folded.eventCount,
    updated_slot: folded.lastSlot,
  };
  return row;
}

// ── in-memory ───────────────────────────────────────────────────────────────

export class MemoryLpVaultStore implements LpVaultStore {
  readonly events = new Map<string, { network: string; ev: LpVaultEvent }>();
  readonly positions = new Map<string, PositionRow>();
  readonly syncCursors = new Map<string, { signature: string; slot: number }>();

  private static pk(network: string, registry: string, user: string): string {
    return `${network}|${registry}|${user}`;
  }

  async upsertEvents(network: string, events: readonly LpVaultEvent[]): Promise<void> {
    for (const ev of events) {
      const k = `${ev.signature}|${ev.ixIndex}`;
      if (!this.events.has(k)) this.events.set(k, { network, ev });
    }
  }

  async loadEvents(network: string, registry: string, user: string): Promise<StoredEvent[]> {
    return [...this.events.values()]
      .filter((r) => r.network === network && r.ev.registry === registry && r.ev.user === user)
      .map(({ ev }) => ({
        kind: ev.kind, slot: ev.slot, signature: ev.signature, ixIndex: ev.ixIndex,
        collateralAtoms: ev.collateralAtoms, lpAmount: ev.lpAmount,
        marketSlab: ev.market, lpMint: ev.lpMint,
      }));
  }

  async loadPosition(network: string, registry: string, user: string): Promise<PositionRow | null> {
    return this.positions.get(MemoryLpVaultStore.pk(network, registry, user)) ?? null;
  }

  async writePosition(row: PositionRow): Promise<void> {
    this.positions.set(MemoryLpVaultStore.pk(row.network, row.registry, row.user_wallet), { ...row });
  }

  async listOpenPositions(network: string, registry: string): Promise<PositionRow[]> {
    return [...this.positions.values()].filter(
      (p) => p.network === network && p.registry === registry &&
        (p.lp_shares !== "0" || (p.onchain_lp_shares !== null && p.onchain_lp_shares !== "0")),
    );
  }

  async listOpenPositionsMany(network: string, registries: readonly string[]): Promise<PositionRow[]> {
    const want = new Set(registries);
    const out: PositionRow[] = [];
    for (const r of want) out.push(...(await this.listOpenPositions(network, r)));
    return out;
  }

  async loadEventsMany(network: string, positions: readonly PositionKeyParts[]): Promise<Map<string, StoredEvent[]>> {
    const out = new Map<string, StoredEvent[]>();
    for (const p of positions) out.set(positionKey(p.registry, p.user_wallet), await this.loadEvents(network, p.registry, p.user_wallet));
    return out;
  }

  async writePositions(rows: readonly PositionRow[]): Promise<void> {
    for (const row of rows) await this.writePosition(row);
  }

  async loadCursor(network: string, registry: string): Promise<string | null> {
    return this.syncCursors.get(`${network}|${registry}`)?.signature ?? null;
  }

  async saveCursor(network: string, registry: string, signature: string, slot: number): Promise<void> {
    this.syncCursors.set(`${network}|${registry}`, { signature, slot });
  }
}

// ── Supabase ────────────────────────────────────────────────────────────────

interface EventRow {
  signature: string;
  ix_index: number;
  kind: LpVaultEventKind;
  slot: number;
  market_slab: string | null;
  lp_mint: string | null;
  collateral_atoms: string;
  lp_amount: string | null;
}

function toStoredEvent(r: EventRow): StoredEvent {
  return {
    kind: r.kind,
    slot: Number(r.slot),
    signature: r.signature,
    ixIndex: r.ix_index,
    collateralAtoms: BigInt(r.collateral_atoms),
    lpAmount: r.lp_amount === null ? null : BigInt(r.lp_amount),
    marketSlab: r.market_slab,
    lpMint: r.lp_mint,
  };
}

const PAGE_SIZE = 1_000;
const MAX_EVENTS = 10_000;
/**
 * Registries (or positions) per `in.(...)` filter of a batched read. 100 base58 keys keep the URL under ~5 KB
 * (positions: under ~9 KB with the registry and wallet lists), the same order as fetchStoredLegsMany's 100 signatures.
 */
const IN_CHUNK = 100;
const MAX_OPEN_POSITIONS = 500_000;
/** numeric columns are selected ::text so u128 values never pass through a JS number. */
const POSITION_COLUMNS = [
  "network", "registry", "user_wallet", "market_slab", "lp_mint",
  "lp_shares::text", "pending_redeem_shares::text", "cost_basis_atoms::text",
  "realized_pnl_atoms::text", "total_deposited_atoms::text", "total_redeemed_atoms::text",
  "basis_known", "inconsistency", "transfer_detected_slot", "onchain_lp_shares::text",
  "reconciled_slot", "event_count", "updated_slot",
].join(",");

export class SupabaseLpVaultStore implements LpVaultStore {
  constructor(private readonly db: SupabaseClient) {}

  async upsertEvents(network: string, events: readonly LpVaultEvent[]): Promise<void> {
    if (events.length === 0) return;
    const rows = events.map((ev) => ({
      signature: ev.signature,
      ix_index: ev.ixIndex,
      network,
      kind: ev.kind,
      program_id: ev.programId,
      market_slab: ev.market,
      registry: ev.registry,
      user_wallet: ev.user,
      lp_mint: ev.lpMint,
      collateral_atoms: ev.collateralAtoms.toString(),
      lp_amount: ev.lpAmount === null ? null : ev.lpAmount.toString(),
      domain: ev.domain,
      slot: ev.slot,
      block_time: ev.blockTime === null ? null : new Date(ev.blockTime * 1000).toISOString(),
    }));
    const { error } = await this.db
      .from("lp_vault_events")
      .upsert(rows, { onConflict: "signature,ix_index", ignoreDuplicates: true });
    if (error) throw new Error(`lp_vault_events upsert: ${error.message}`);
  }

  async loadEvents(network: string, registry: string, user: string): Promise<StoredEvent[]> {
    // PostgREST silently caps every response at its max_rows (Supabase default 1000), so a
    // single .limit() read can return a truncated history with no error. Page with .range()
    // under a total order and advance by what the server actually returned.
    const rows: EventRow[] = [];
    for (;;) {
      const { data, error } = await this.db
        .from("lp_vault_events")
        .select("signature,ix_index,kind,slot,market_slab,lp_mint,collateral_atoms::text,lp_amount::text")
        .eq("network", network)
        .eq("registry", registry)
        .eq("user_wallet", user)
        .order("slot", { ascending: true })
        .order("signature", { ascending: true })
        .order("ix_index", { ascending: true })
        .range(rows.length, rows.length + PAGE_SIZE - 1);
      if (error) throw new Error(`lp_vault_events select: ${error.message}`);
      const page = (data ?? []) as unknown as EventRow[];
      if (page.length === 0) break;
      rows.push(...page);
      if (rows.length >= MAX_EVENTS) {
        // A fold over a truncated history would be silently wrong. Refuse instead.
        throw new Error(`lp_vault_events: ${registry}/${user} has >= ${MAX_EVENTS} events; fold refused`);
      }
    }
    return rows.map(toStoredEvent);
  }

  async loadPosition(network: string, registry: string, user: string): Promise<PositionRow | null> {
    const { data, error } = await this.db
      .from("lp_vault_positions")
      .select(POSITION_COLUMNS)
      .eq("network", network)
      .eq("registry", registry)
      .eq("user_wallet", user)
      .maybeSingle();
    if (error) throw new Error(`lp_vault_positions select: ${error.message}`);
    return (data as unknown as PositionRow | null) ?? null;
  }

  async writePosition(row: PositionRow): Promise<void> {
    const { error } = await this.db
      .from("lp_vault_positions")
      .upsert({ ...row, updated_at: new Date().toISOString() }, { onConflict: "network,registry,user_wallet" });
    if (error) throw new Error(`lp_vault_positions upsert: ${error.message}`);
  }

  async listOpenPositions(network: string, registry: string): Promise<PositionRow[]> {
    // Paged for the same max_rows reason as loadEvents. Keyset (user_wallet > last) rather than
    // offset: writePosition can zero a row mid-read, and an offset page would then skip a live one.
    // user_wallet is unique per (network, registry), so it is a total order.
    const out: PositionRow[] = [];
    let last: string | null = null;
    const seen = new Set<string>();
    for (;;) {
      let q = this.db
        .from("lp_vault_positions")
        .select(POSITION_COLUMNS)
        .eq("network", network)
        .eq("registry", registry)
        .or("lp_shares.gt.0,onchain_lp_shares.gt.0");
      if (last !== null) q = q.gt("user_wallet", last);
      const { data, error } = await q.order("user_wallet", { ascending: true }).range(0, PAGE_SIZE - 1);
      if (error) throw new Error(`lp_vault_positions list: ${error.message}`);
      const page = (data ?? []) as unknown as PositionRow[];
      if (page.length === 0) break;
      // Order is the server collation, not JS string order, so detect a stuck cursor by repeat.
      for (const r of page) {
        if (seen.has(r.user_wallet)) {
          throw new Error(`lp_vault_positions list: cursor did not advance past ${last}; refused`);
        }
        seen.add(r.user_wallet);
      }
      last = page[page.length - 1]!.user_wallet;
      out.push(...page);
      if (out.length >= MAX_OPEN_POSITIONS) {
        throw new Error(`lp_vault_positions list: ${registry} has >= ${MAX_OPEN_POSITIONS} open positions; refused`);
      }
    }
    return out;
  }

  async listOpenPositionsMany(network: string, registries: readonly string[]): Promise<PositionRow[]> {
    const out: PositionRow[] = [];
    const unique = [...new Set(registries)];
    for (let i = 0; i < unique.length; i += IN_CHUNK) {
      const chunk = unique.slice(i, i + IN_CHUNK);
      // Keyset-paged like listOpenPositions (an offset page would skip a live row if writePosition zeroes an earlier one
      // mid-read), over the total order (registry, user_wallet), which is unique per network. PostgREST ANDs repeated `or`.
      let last: PositionRow | null = null;
      const seen = new Set<string>();
      let got = 0;
      for (;;) {
        let q = this.db
          .from("lp_vault_positions")
          .select(POSITION_COLUMNS)
          .eq("network", network)
          .in("registry", chunk)
          .or("lp_shares.gt.0,onchain_lp_shares.gt.0");
        if (last !== null) q = q.or(`registry.gt.${last.registry},and(registry.eq.${last.registry},user_wallet.gt.${last.user_wallet})`);
        const { data, error } = await q
          .order("registry", { ascending: true })
          .order("user_wallet", { ascending: true })
          .range(0, PAGE_SIZE - 1);
        if (error) throw new Error(`lp_vault_positions list: ${error.message}`);
        const page = (data ?? []) as unknown as PositionRow[];
        if (page.length === 0) break;
        // Order is the server collation, not JS string order, so detect a stuck cursor by repeat.
        for (const r of page) {
          const k = positionKey(r.registry, r.user_wallet);
          if (seen.has(k)) throw new Error(`lp_vault_positions list: cursor did not advance past ${last?.registry}/${last?.user_wallet}; refused`);
          seen.add(k);
        }
        last = page[page.length - 1]!;
        out.push(...page);
        got += page.length;
        if (got >= MAX_OPEN_POSITIONS) {
          throw new Error(`lp_vault_positions list: ${chunk.length} registries have >= ${MAX_OPEN_POSITIONS} open positions; refused`);
        }
      }
    }
    return out;
  }

  async loadEventsMany(network: string, positions: readonly PositionKeyParts[]): Promise<Map<string, StoredEvent[]>> {
    const out = new Map<string, StoredEvent[]>();
    const wanted: PositionKeyParts[] = [];
    for (const p of positions) {
      const k = positionKey(p.registry, p.user_wallet);
      if (out.has(k)) continue;
      out.set(k, []);
      wanted.push(p);
    }
    for (let i = 0; i < wanted.length; i += IN_CHUNK) {
      const chunk = wanted.slice(i, i + IN_CHUNK);
      const registries = [...new Set(chunk.map((p) => p.registry))];
      const users = [...new Set(chunk.map((p) => p.user_wallet))];
      const own = new Set(chunk.map((p) => positionKey(p.registry, p.user_wallet)));
      // registry IN (...) AND user IN (...) is a superset of this chunk's pairs; rows of other pairs are dropped below,
      // including pairs another chunk owns (a wallet with positions in vaults of two chunks), or they would be folded twice.
      // Ordered so each position's events arrive in loadEvents order (slot, signature, ix_index) and paging is stable.
      for (let got = 0; ; ) {
        const { data, error } = await this.db
          .from("lp_vault_events")
          .select("registry,user_wallet,signature,ix_index,kind,slot,market_slab,lp_mint,collateral_atoms::text,lp_amount::text")
          .eq("network", network)
          .in("registry", registries)
          .in("user_wallet", users)
          .order("registry", { ascending: true })
          .order("user_wallet", { ascending: true })
          .order("slot", { ascending: true })
          .order("signature", { ascending: true })
          .order("ix_index", { ascending: true })
          .range(got, got + PAGE_SIZE - 1);
        if (error) throw new Error(`lp_vault_events select: ${error.message}`);
        const page = (data ?? []) as unknown as (EventRow & PositionKeyParts)[];
        if (page.length === 0) break;
        got += page.length;
        for (const r of page) {
          const k = positionKey(r.registry, r.user_wallet);
          if (!own.has(k)) continue;
          const list = out.get(k)!;
          list.push(toStoredEvent(r));
          if (list.length >= MAX_EVENTS) {
            // Same refusal as loadEvents: a fold over a truncated history would be silently wrong.
            throw new Error(`lp_vault_events: ${r.registry}/${r.user_wallet} has >= ${MAX_EVENTS} events; fold refused`);
          }
        }
      }
    }
    return out;
  }

  async writePositions(rows: readonly PositionRow[]): Promise<void> {
    if (rows.length === 0) return;
    const updatedAt = new Date().toISOString();
    // One upsert = one INSERT ... ON CONFLICT statement: PostgreSQL applies all rows or none.
    const { error } = await this.db
      .from("lp_vault_positions")
      .upsert(rows.map((r) => ({ ...r, updated_at: updatedAt })), { onConflict: "network,registry,user_wallet" });
    if (error) throw new Error(`lp_vault_positions upsert: ${error.message}`);
  }

  // GH#231: best-effort on purpose. `lp_vault_sync_cursor` is applied by hand like
  // `skipped_signatures`, and losing the cursor only costs a re-page of history that the
  // chunked drain handles anyway -- it must never be the reason a vault stops syncing.
  async loadCursor(network: string, registry: string): Promise<string | null> {
    const { data, error } = await this.db
      .from("lp_vault_sync_cursor")
      .select("signature")
      .eq("network", network)
      .eq("registry", registry)
      .maybeSingle();
    if (error) {
      cursorTableUnavailable("load", registry, error.message);
      return null;
    }
    return (data as { signature: string } | null)?.signature ?? null;
  }

  async saveCursor(network: string, registry: string, signature: string, slot: number): Promise<void> {
    const { error } = await this.db
      .from("lp_vault_sync_cursor")
      .upsert({ network, registry, signature, slot, updated_at: new Date().toISOString() }, { onConflict: "network,registry" });
    if (error) cursorTableUnavailable("save", registry, error.message);
  }
}

/**
 * Log a cursor-table failure once per (op, registry) per process: without the table the
 * indexer is back to an in-memory cursor, which is a degradation worth seeing in the logs
 * but not worth repeating every 30 s.
 */
const cursorWarned = new Set<string>();
function cursorTableUnavailable(op: "load" | "save", registry: string, message: string): void {
  const key = `${op}:${registry}`;
  if (cursorWarned.has(key)) return;
  cursorWarned.add(key);
  logger.error("lp_vault_sync_cursor unavailable: falling back to an in-memory cursor for this vault (apply supabase/migrations/20261015120000_lp_vault_sync_cursor.sql)", { op, registry, error: message });
}

/** Test hook. */
export function resetCursorWarnings(): void {
  cursorWarned.clear();
}
