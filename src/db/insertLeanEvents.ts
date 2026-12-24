import { createLogger, getSupabase, captureException } from "@percolatorct/shared";
import { CURRENT_NETWORK } from "../network.js";
import type { LeanEventRow } from "../lean/types.js";

const logger = createLogger("indexer:lean-events");

/** Re-log a missing-table condition at most this often (the migration is applied by hand). */
const TABLE_MISSING_RELOG_MS = 10 * 60_000;
let lastMissingLog = 0;
let missingTotal = 0;
let writtenTotal = 0;
let failedTotal = 0;

/** A lean_events write failed for a possibly transient reason (DB down, timeout, 5xx): thrown so the caller retries / answers 5xx. */
export class LeanEventWriteError extends Error {
  constructor(message: string, readonly count: number, readonly code?: string) {
    super(message);
    this.name = "LeanEventWriteError";
  }
}

export function getLeanEventStats(): { written: number; droppedTableMissing: number; writeFailed: number } {
  return { written: writtenTotal, droppedTableMissing: missingTotal, writeFailed: failedTotal };
}
export function resetLeanEventStats(): void {
  lastMissingLog = 0;
  missingTotal = 0;
  writtenTotal = 0;
  failedTotal = 0;
}

/** kinds added by 20261223000000_lean_events_repin_kinds.sql */
const REPIN_KINDS: ReadonlySet<string> = new Set(["vault_module_event", "unknown_instruction"]);

/** Postgres undefined_table (42P01) or PostgREST "table not in schema cache" (PGRST205 / 404). */
function isTableMissing(error: { code?: string; message?: string }): boolean {
  return error.code === "42P01" || error.code === "PGRST205" || /relation .*lean_events.* does not exist|Could not find the table/i.test(error.message ?? "");
}

/**
 * Write Lean events. Idempotent: upsert on (signature, ix_index, inner_index, network), duplicates ignored, so a re-delivered
 * or re-polled transaction writes nothing twice. A missing table (migration 20261214160000 not applied) drops the rows with one
 * loud error per 10 minutes. A kind CHECK violation (migration 20261223000000 not applied) drops only the rows of the newer kinds,
 * loudly, and writes the rest. Any other failure is counted, alerted and THROWN.
 * @returns the number of rows submitted successfully.
 */
export async function insertLeanEvents(rows: readonly LeanEventRow[]): Promise<number> {
  if (rows.length === 0) return 0;
  try {
    const network = CURRENT_NETWORK;
    const { error } = await getSupabase()
      .from("lean_events")
      .upsert(
        rows.map((r) => ({ ...r, network })),
        { onConflict: "signature,ix_index,inner_index,network", ignoreDuplicates: true },
      );
    if (error) {
      if (isTableMissing(error)) {
        missingTotal += rows.length;
        const now = Date.now();
        if (now - lastMissingLog >= TABLE_MISSING_RELOG_MS) {
          lastMissingLog = now;
          logger.error("lean_events table is missing: Lean events are NOT being recorded (apply supabase/migrations/20261214160000_lean_events.sql)", {
            metric: "indexer_lean_events_dropped_total",
            dropped: missingTotal,
            code: error.code,
          });
        }
        return 0;
      }
      const known = rows.filter((r) => !REPIN_KINDS.has(r.kind));
      if (error.code === "23514" && known.length < rows.length) {
        logger.error("lean_events rejects a newer kind: those rows are NOT recorded (apply supabase/migrations/20261223000000_lean_events_repin_kinds.sql)", {
          metric: "indexer_lean_events_dropped_total",
          dropped: rows.length - known.length,
          code: error.code,
        });
        return insertLeanEvents(known);
      }
      throw writeFailed(rows.length, error.message, error.code, error);
    }
    writtenTotal += rows.length;
    return rows.length;
  } catch (err) {
    if (err instanceof LeanEventWriteError) throw err;
    throw writeFailed(rows.length, err instanceof Error ? err.message : String(err), undefined, err);
  }
}

function writeFailed(count: number, message: string, code: string | undefined, cause: unknown): LeanEventWriteError {
  failedTotal += count;
  logger.error("lean_events write FAILED: Lean events not recorded for this batch (caller will retry)", {
    metric: "indexer_lean_events_write_failed_total",
    count,
    total: failedTotal,
    code,
    error: message,
  });
  try {
    captureException(cause instanceof Error ? cause : new Error(message), { tags: { context: "lean-events-write-failed" } });
  } catch {
    /* alerting must not break ingestion */
  }
  return new LeanEventWriteError(`lean_events write failed: ${message}`, count, code);
}
