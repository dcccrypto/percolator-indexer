/**
 * Records ONE Lean transaction: decode (src/lean/decode.ts) and write every row family through the indexer's existing writers.
 * Same shape as services/v22LogEvents.ts (`recordV22LogEvents`): a function the ingestion paths (webhook, stream, poll) call with a
 * transaction and the account states they have; this PR adds the decoder and this glue, and does NOT wire a path to it (see
 * RESULT.md "not wired").
 *
 * Order matters: `trades.slab_address` is a foreign key to `markets`, so market rows go first; trades next; then the events.
 * Idempotent end to end (every writer dedupes on its own key), so a re-delivered transaction changes nothing.
 */
import { insertMarketRow, updateMarketStatus, type InsertMarketRowResult } from "../db/insertMarketRow.js";
import { insertTradeRows, type IndexerTradeRow } from "../db/insertTradeRow.js";
import { insertLeanEvents } from "../db/insertLeanEvents.js";
import { decodeLeanTransaction } from "../lean/decode.js";
import type { IndexerMarketRow } from "../db/insertMarketRow.js";
import type { LeanDecoded, LeanEventRow, LeanPrograms, LeanTx, PositionContext, SeatLookup, StateReader } from "../lean/types.js";
import type { SeatOwner } from "../lean/seats.js";
import type { LpVaultEvent } from "../lpVault/decoder.js";
import { CURRENT_NETWORK } from "../network.js";

export interface LeanRecorderDeps {
  insertMarketRow: (row: IndexerMarketRow) => Promise<InsertMarketRowResult>;
  insertTradeRows: (rows: IndexerTradeRow[]) => Promise<unknown[]>;
  insertLeanEvents: (rows: readonly LeanEventRow[]) => Promise<number>;
  /** Launcher v10 listing change (`markets.status`); optional so a caller without the writer simply does not list / unlist */
  setMarketStatus?: (slab: string, status: "active" | "unverified") => Promise<boolean>;
  /** the LP-vault event sink (SupabaseLpVaultStore.upsertEvents in production) */
  upsertLpVaultEvents: (network: string, events: readonly LpVaultEvent[]) => Promise<void>;
  /** run the writers of one transaction as ONE database transaction (the local store); absent = each writer commits by itself */
  transaction?: <T>(fn: () => Promise<T>) => Promise<T>;
  /** lookups of rows recorded earlier, for what one transaction cannot show (the owner / size of a position closed by a wind-down ClearDeadLeg); without it such a close is an event only */
  positionContext?: PositionContext;
  /** the wallet of a RiskController seat recorded earlier, and the writer that records one (the local store); without them only the seats of one ingest pass are known */
  walletOfSeat?: SeatLookup;
  rememberSeats?: (seats: readonly SeatOwner[]) => void;
  /** drop what an earlier reading of this transaction wrote about its Core Op 12 / 13 / 15 (rewrite-v1): the new reading, `now`, replaces it. A row that is in `now` changes in place. `ahead`: a reading ahead of older transactions says nothing about a Core Op 13, so what is there of one stays */
  forgetCloses?: (signature: string, now: readonly IndexerTradeRow[], ahead?: boolean) => void;
  /** drop what an earlier reading of this transaction told as unknown: the new reading tells everything that is still unknown */
  forgetTold?: (signature: string) => void;
}

export interface RecordLeanResult {
  decoded: LeanDecoded;
  marketsInserted: number;
  tradesWritten: number;
  /** Launcher listing changes applied to an existing markets row */
  marketStatusApplied: number;
  /** trade rows not written because their market is not (yet) known to the caller, or insertMarketRow refused it in this transaction */
  tradesSkippedUnknownMarket: number;
  eventsWritten: number;
  lpVaultEvents: number;
}

export async function recordLeanTransaction(
  tx: LeanTx,
  programs: LeanPrograms,
  states: StateReader,
  deps: LeanRecorderDeps,
  opts: { isKnownMarket?: (slab: string) => boolean; walletOfSeat?: SeatLookup } = {},
): Promise<RecordLeanResult> {
  const decoded = decodeLeanTransaction(tx, programs, states, deps.positionContext, opts.walletOfSeat ?? deps.walletOfSeat);
  if (decoded.seats.length) deps.rememberSeats?.(decoded.seats);
  if (programs.coreRules === "rewrite-v1" && (decoded.unresolved.some((u) => u.op === "Liquidate") || decoded.events.some((e) => e.kind === "dead_leg_cleared" || (e.kind === "liquidation" && !(e.detail as { by_trade?: boolean }).by_trade)))) deps.forgetCloses?.(tx.signature, decoded.trades);
  const known = new Set<string>();
  // the writer refused the market: its row is retired, or the slab's row belongs to another network. Either row still satisfies
  // the trades foreign key, so without this the fill would land; the refusal wins over the caller's answer and the default.
  const refused = new Set<string>();
  let marketsInserted = 0;
  for (const m of decoded.markets) {
    const r = await deps.insertMarketRow(m.row);
    if (r === "inserted") marketsInserted++;
    if (r === "inserted" || r === "exists") known.add(m.row.slab_address);
    else refused.add(m.row.slab_address);
  }
  // Launcher v10: Activate / Unverify change the listing of a market that an EARLIER transaction created (or this one did, above).
  let marketStatusApplied = 0;
  for (const c of decoded.marketStatus) {
    if (!c.slab_address || !deps.setMarketStatus) continue;
    if (await deps.setMarketStatus(c.slab_address, c.status)) marketStatusApplied++;
  }
  // A fill in the same transaction as the market's creation is fine (markets go first) unless the writer refused it; otherwise the caller says what it knows.
  const isKnown = (slab: string) => !refused.has(slab) && (known.has(slab) || (opts.isKnownMarket ? opts.isKnownMarket(slab) : true));
  const trades = decoded.trades.filter((t) => isKnown(t.slab_address));
  // only by a reading that has something to say about its fills, and whose rows are written
  if (trades.length === decoded.trades.length && (trades.length || decoded.events.some((e) => e.kind === "unresolved_fill"))) deps.forgetTold?.(tx.signature);
  const written = trades.length ? await deps.insertTradeRows(trades) : [];
  const eventsWritten = await deps.insertLeanEvents(decoded.events);
  if (decoded.lpVaultEvents.length) await deps.upsertLpVaultEvents(CURRENT_NETWORK, decoded.lpVaultEvents);
  return {
    decoded,
    marketsInserted,
    tradesWritten: written.length,
    marketStatusApplied,
    tradesSkippedUnknownMarket: decoded.trades.length - trades.length,
    eventsWritten,
    lpVaultEvents: decoded.lpVaultEvents.length,
  };
}

/** Production wiring of the writers. */
export async function defaultLeanRecorderDeps(): Promise<LeanRecorderDeps> {
  const { getSupabase } = await import("@percolatorct/shared");
  const { SupabaseLpVaultStore } = await import("../lpVault/store.js");
  const store = new SupabaseLpVaultStore(getSupabase());
  return {
    insertMarketRow,
    setMarketStatus: updateMarketStatus,
    insertTradeRows,
    insertLeanEvents,
    upsertLpVaultEvents: (network, events) => store.upsertEvents(network, events),
  };
}
