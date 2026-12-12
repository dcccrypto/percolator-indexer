import { getProgramIds } from "../lib/programIds.js";
import { breakerAlertPolls, createBreakerTracker, fetchParsedTxsTolerant, type TolerantFetchResult } from "../lib/tolerantTxFetch.js";
import { parseMaxWriteHolds, parsePollIntervalMs, parseRpcMinIntervalMs, parseWriteOutageAlertMs, parseWriteOutageRealertMs } from "../lib/indexerEnv.js";
import { recordSkippedSignatures } from "../lib/skippedSignatures.js";
import { Connection, PublicKey, type ParsedTransactionWithMeta } from "@solana/web3.js";
import { IX_TAG, detectSlabLayout } from "@percolatorct/sdk";
import { hasWrapperMagic, readAssetMarkEwmaE6, reportUnknownLayout } from "../layout/resolve.js";
import { config, getConnection, eventBus, decodeBase58, withRetry, createLogger, captureException } from "@percolatorct/shared";
import { getMarketRowsCached, type MarketRowLite } from "../db/marketRows.js";
import { unwrapEvictAndTradeIx } from "../parsers/evictTrade.js";
import { isBlockedSlab } from "../blocklist.js";
import { insertTradeRow, insertTradeRows, tradeKey, type IndexerTradeRow, type TradeSizeProvenance } from "../db/insertTradeRow.js";
import { recordV22LogEvents } from "./v22LogEvents.js";
import { rawInstructionsFromParsedTx } from "../parsers/v22Events.js";
import {
  parsePercolatorLiquidations,
  decodeV18SingleFill,
  decodeV18BatchLegs,
  computeFeeUsd,
  isRebalanceReduceTag,
  decodeRebalanceReduce,
  REBALANCE_REDUCE_MARKET_ACCOUNT_IDX,
} from "../parsers/percolatorTxParser.js";
import { resolveRebalanceReduce } from "../db/traderNetPosition.js";
import { IN_CHUNK, fetchStoredLegs, fetchStoredLegsMany, fillAlreadyStored, cpiFillAlreadyStored, reduceAlreadyStored, type StoredLeg } from "../db/storedLegs.js";
import { cpiEvidenceFromParsed } from "../parsers/percolatorTxParser.js";
import { resolveCpiLeg } from "../parsers/matcherFill.js";
import { readAssetEffectivePriceE6 } from "../parsers/markPrice.js";
import { cachedLotExp, perLotPrice, lotExpOfSlabData, noteLotExps, perTokenPrice, resolveLotExp } from "../parsers/lotScale.js";
import { makeMatcherContextReader } from "../lib/matcherCtx.js";
import { BoundedTtlMap } from "../lib/boundedTtlMap.js";
import { RpcLimiter, paceConnection } from "../lib/rpcLimiter.js";
import { deadlineConnection } from "../lib/rpcDeadline.js";
import { loopLiveness, staleBudgetMs } from "../lib/loopLiveness.js";
import { indexLag } from "../lib/indexLag.js";
import { loadTradeCursors, saveTradeCursor } from "../db/tradeCursor.js";

const logger = createLogger("indexer:trade-indexer");

/**
 * Oldest-first state of one slab window. `pending` (poll path only) holds the fill rows of the transactions
 * processed so far that are not written yet: they go out in one upsert per FLUSH_AT rows, and always before a
 * tag 44 is resolved (it reads the indexed fills) and before the cursor moves. Without `pending` every fill is
 * written at once (one insert each), as before.
 */
interface PassState {
  earlier: Set<string>;
  incomplete: boolean;
  stored?: Map<string, StoredLeg[]> | null;
  pending?: Array<{ row: IndexerTradeRow; onNew: () => void }>;
  /** Rows a flush actually wrote (duplicates excluded). */
  newCount?: number;
  /** A fill / liquidation row could not be written (insert threw): the cursor must not pass this window. */
  writeFailed?: boolean;
  /** Full signatures whose write (or processing) failed in this pass. */
  failedSigs?: Set<string>;
  /** Writes that completed without throwing (a duplicate counts): proves the database answered in this pass. */
  writesOk?: number;
  /** Stored-leg reads that completed (also proves the database answered when a retry pass skips already-stored fills). */
  readsOk?: number;
}
/** Mark one signature as failed in this pass: the cursor must not pass it. */
function markFailed(pass: PassState, sig: string | null | undefined, opts: { keepComplete?: boolean } = {}): void {
  if (!opts.keepComplete) pass.incomplete = true;
  pass.writeFailed = true;
  (pass.failedSigs ??= new Set()).add(sig ?? "?");
}
const FLUSH_AT = 200;
/** Polls a signature may hold the cursor for an unreadable market account before it is recorded for re-index. */
const MAX_LOT_READ_HOLDS = 5;
/**
 * Polls a confirmed signature may hold the cursor while getParsedTransactions answers null for it (the node that
 * answered has not got it yet, e.g. a lagging node behind a load balancer) before it is recorded for re-index.
 * Same rule as LpVaultIndexer.syncRegistry (`getTransaction returned null` throws, cursor held), but bounded, so a
 * signature that never resolves cannot stall the slab forever.
 */
const MAX_NULL_TX_HOLDS = 5;
/**
 * Polls a slab's cursor may be held because its window ended on an empty `before` page after a short page and no two
 * reads of it agreed yet (EMPTY-PAGE-1). A truthful window is confirmed by the next poll (one poll of delay); only a
 * node that answers differently on every read reaches this bound, and then the cursor commits with an alert.
 */
const MAX_EMPTY_PAGE_HOLDS = 5;
interface WindowCheck { until: string; newest: string; seen: Set<string>; holds: number }

/**
 * A failed DB write holds the slab's cursor so the same signatures are retried every poll. It never gives up on
 * a database that is down (no write of the pass succeeded): it keeps holding and raises an outage alert once the
 * outage has lasted WRITE_OUTAGE_ALERT_MS (repeated every WRITE_OUTAGE_REALERT_MS). Only a signature that fails
 * on its own while other writes of the same pass succeed (the database is up: a poison row) is counted, and
 * after MAX_WRITE_HOLDS such polls that one signature is skipped with an alert naming it (manual backfill).
 */
export const MAX_WRITE_HOLDS = parseMaxWriteHolds(process.env.INDEXER_MAX_WRITE_HOLDS, (m, c) => logger.warn(m, c));
const WRITE_OUTAGE_ALERT_MS = parseWriteOutageAlertMs(process.env.INDEXER_WRITE_OUTAGE_ALERT_MS, (m, c) => logger.warn(m, c));
const WRITE_OUTAGE_REALERT_MS = parseWriteOutageRealertMs(process.env.INDEXER_WRITE_OUTAGE_REALERT_MS, (m, c) => logger.warn(m, c));
interface WriteHold {
  since: number;
  lastAlertAt: number;
  sigFails: Map<string, number>;
  /** Judged poison (skip) but its skipped_signatures record has not landed: held, and retried as poison next pass. */
  unrecorded?: Set<string>;
}

/** The matcher-context read failed in transport; this signature is retried once before falling back. */

class CtxReadRetry extends Error {
  constructor(readonly signature: string) { super("matcher context read failed; signature will be retried"); }
}

/** Alert (error log + Sentry) when a slab's cursor has been held by the mass-skip breaker for K consecutive polls. */
const breakerTracker = createBreakerTracker(breakerAlertPolls(), (slab, polls) => {
  logger.error("ALERT: cursor held by the mass-skip circuit breaker for consecutive polls: signatures are unreadable and are NOT being skipped; investigate the RPC / reader", { slab, consecutivePolls: polls });
  captureException(new Error(`indexer cursor held by mass-skip breaker for ${polls} consecutive polls (slab ${slab})`), { tags: { context: "indexer-breaker-held" }, extra: { slab, polls } });
});

/**
 * v18 trade tags to index.
 *
 * TradeCpiV2 (alias TradeCpiV=105) is NOT a valid v18 wrapper instruction — removed.
 * BatchTradeNoCpi (66) and BatchTradeCpi (67) emit fills and are included.
 */
const TRADE_TAGS = new Set<number>([
  IX_TAG.TradeNoCpi,      // 6
  IX_TAG.TradeCpi,        // 10
  IX_TAG.BatchTradeNoCpi, // 66
  IX_TAG.BatchTradeCpi,   // 67
]);

/**
 * getSignaturesForAddress for (until, newest], newest-first. Without `until` it is one call of `limit` (the first
 * pass is a bounded look-back, not a window). With `until`, it pages on with `before` = the page's oldest signature
 * until a page brings nothing new (empty: the cursor was reached) or MAX_SIGNATURE_PAGES. A SHORT page does not end
 * the walk: a node behind a load balancer can cut a page short while older signatures above the cursor remain, and
 * stopping there committed the cursor past them for good (RPC fault replay, "shortpage": 40 of 247 fills lost). So
 * each short page costs one extra `before` call, which answers empty when the cursor really was reached.
 * That empty answer cannot be told from a node that falsely answers a `before` page empty while older signatures
 * remain (EMPTY-PAGE-1), so a walk that had a short page and ended on an empty `before` page is returned as
 * `unconfirmed`: the caller processes it but commits the cursor only once a second read agrees (see confirmWindow).
 * Each page has its own retries; a page that still fails throws, and the caller then returns with the cursor
 * untouched, so the next poll re-reads the same window. Only the page bound (and a full page of repeats from a
 * misbehaving RPC) cut the window short; both are logged.
 */
async function fetchSignatureWindow(
  connection: Connection,
  slabPk: PublicKey,
  limit: number,
  until: string | undefined,
  slabAddress: string,
): Promise<{ sigs: Awaited<ReturnType<Connection["getSignaturesForAddress"]>>; unconfirmed: boolean }> {
  const page = (before?: string) => withRetry(
    () => connection.getSignaturesForAddress(slabPk, { limit, ...(before ? { before } : {}), ...(until ? { until } : {}) }),
    { maxRetries: 3, baseDelayMs: 1000, label: `getSignaturesForAddress(${slabAddress.slice(0, 8)})` },
  );
  const out = await page();
  if (!until) return { sigs: out, unconfirmed: false };
  let short = out.length < limit;
  const seen = new Set(out.map((s) => s.signature));
  let raw = out; // last page as returned; `fresh` drops any repeat
  let fresh = out;
  for (let pages = 1; fresh.length > 0; pages++) {
    if (pages >= MAX_SIGNATURE_PAGES) {
      // Past the bound the window is processed as far as it was read and the cursor still moves to the newest,
      // which skips the older remainder (the pre-pagination behaviour, at MAX_SIGNATURE_PAGES times the volume).
      logger.error("signature window exceeds TRADE_MAX_SIGNATURE_PAGES; older signatures in it are not polled", { slab: slabAddress, pages, signatures: out.length });
      captureException(new Error(`trade poll window truncated at ${out.length} signatures (slab ${slabAddress})`), { tags: { context: "trade-indexer-window-truncated" }, extra: { slab: slabAddress, pages } });
      break;
    }
    raw = await page(raw[raw.length - 1].signature);
    if (raw.length === 0) return { sigs: out, unconfirmed: short };
    if (raw.length < limit) short = true;
    fresh = raw.filter((s) => !seen.has(s.signature));
    for (const s of fresh) seen.add(s.signature);
    out.push(...fresh);
    if (fresh.length === 0 && raw.length >= limit) {
      logger.error("getSignaturesForAddress returned a full page of signatures already seen; window walk stopped", { slab: slabAddress, signatures: out.length });
    }
  }
  return { sigs: out, unconfirmed: false };
}

function readPositiveIntEnv(name: string, fallback: number, max?: number): number {
  const raw = process.env[name];
  if (!raw) return fallback;
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed <= 0) return fallback;
  return max ? Math.min(parsed, max) : parsed;
}

/** Page size of each getSignaturesForAddress call (and the whole window when the slab has no cursor yet) */
const MAX_SIGNATURES = readPositiveIntEnv("TRADE_MAX_SIGNATURES", 50, 100);

/**
 * With a cursor, the window (cursor, newest] is paged until it is exhausted, so a window longer than one page is
 * not cut down to its newest MAX_SIGNATURES (the cursor then moves past the rest and they are never polled).
 * This only bounds a runaway walk, e.g. after a long outage: 20 pages of 50 is 1,000 signatures (the tx cache size),
 * about 40 minutes at the ~25/min of the v2.2 markets, against ~125 in a normal 5-minute poll.
 */
const MAX_SIGNATURE_PAGES = readPositiveIntEnv("TRADE_MAX_SIGNATURE_PAGES", 20, 1_000);

/** Liveness name of the poll loop (lib/loopLiveness.ts). */
export const TRADE_POLL_LOOP = "tradePoll";

/** Poll interval for trade indexing (5 minutes — backup/backfill only, primary is webhook) */
const POLL_INTERVAL_MS = parsePollIntervalMs(process.env.TRADE_POLL_INTERVAL_MS, (m, c) => logger.warn(m, c));

/** Initial backfill: fetch more signatures on first run */
const BACKFILL_SIGNATURES = readPositiveIntEnv("TRADE_BACKFILL_SIGNATURES", 100, 100);

/** Helius historical-data batch cap is 100. Keep ours lower to avoid bursty catches. */
const TX_BATCH_SIZE = readPositiveIntEnv("INDEXER_TX_BATCH_SIZE", 10, 100);
const TX_FETCH_RETRIES = readPositiveIntEnv("INDEXER_TX_FETCH_RETRIES", 2, 5);
const STARTUP_BACKFILL_ENABLED = process.env.INDEXER_STARTUP_BACKFILL_ENABLED !== "false";

/**
 * Parsed transactions shared across slabs. One keeper crank transaction touches several markets, so the
 * same signature shows up in several slabs' getSignaturesForAddress windows of one pass (recorded on the
 * 6 v2.2 markets: 600 signatures, 167 unique). A signature's transaction never changes, so each one is
 * fetched once and reused for the other slabs. Only successfully fetched, non-null transactions are kept;
 * bounded by entries (INDEXER_TX_CACHE_MAX) and age. INDEXER_TX_CACHE_DISABLED=true turns it off.
 */
/**
 * Minimum gap between two history RPC calls (getSignaturesForAddress / getParsedTransactions), shared by backfill and
 * poll. Replaces the fixed 1 s / 0.5 s sleep per market. 125 ms = 8 calls/s, under the 10 req/s of a free Helius plan.
 * 0 disables pacing.
 */
const RPC_MIN_INTERVAL_MS = parseRpcMinIntervalMs(process.env.TRADE_RPC_MIN_INTERVAL_MS, (m, c) => logger.warn(m, c));
const TX_CACHE_MAX = readPositiveIntEnv("INDEXER_TX_CACHE_MAX", 1_000, 10_000);
const TX_CACHE_TTL_MS = 10 * 60_000;
const TX_CACHE_ENABLED = process.env.INDEXER_TX_CACHE_DISABLED !== "true";

/**
 * TradeIndexerPolling — backup/backfill trade indexer using on-chain polling.
 *
 * Primary indexing is now webhook-driven (see HeliusWebhookManager + webhook routes).
 * This poller runs on startup for backfill, then every 5 minutes as a catchall.
 *
 * Polls all active markets periodically to catch any missed trades.
 */
export class TradeIndexerPolling {
  /** Track last indexed signature per slab to avoid re-processing */
  private lastSignature = new Map<string, string>();
  /** The durable cursors are read once per process, before the first window of the first slab. */
  private cursorsLoaded: Promise<void> | null = null;
  private loadDurableCursors(): Promise<void> {
    this.cursorsLoaded ??= loadTradeCursors().then((m) => {
      // Never overwrite a cursor this process already moved.
      for (const [slab, sig] of m) if (!this.lastSignature.has(slab)) this.lastSignature.set(slab, sig);
    });
    return this.cursorsLoaded;
  }
  /** Move the cursor past a window that is fully committed: memory first, then the durable row (best effort). */
  private async commitCursor(slabAddress: string, signature: string): Promise<void> {
    this.lastSignature.set(slabAddress, signature);
    this.holdAnchor.delete(slabAddress);
    this.windowChecks.delete(slabAddress);
    await saveTradeCursor(slabAddress, signature);
  }
  /** Per-slab hold state of a failed write (see MAX_WRITE_HOLDS). Per instance. */
  private writeHolds = new Map<string, WriteHold>();
  /** Per-slab full signatures whose write failed and are still held; re-added to the next window if it no longer reaches them. */
  private heldSigs = new Map<string, Set<string>>();
  /**
   * Per slab: polls each signature has held that slab's cursor because its transaction read as null (MAX_NULL_TX_HOLDS).
   * Per slab, not per signature: one crank tx is in several slabs' windows, and each slab's hold counts on its own.
   * A slab's entry goes when its cursor commits (every held signature is then behind it).
   */
  private nullTxHolds = new Map<string, Map<string, number>>();
  /**
   * Per-slab `until` boundary for a slab with no cursor yet whose window was held: the oldest signature of the first
   * held window. Later retries page (anchor, newest], so signatures that arrive during a hold are not cut off by the
   * newest-limit first-poll window. Cleared when the cursor commits.
   */
  private holdAnchor = new Map<string, string>();
  /** Per slab: the last read of an unconfirmed window (see MAX_EMPTY_PAGE_HOLDS). Cleared when the cursor commits. */
  private windowChecks = new Map<string, WindowCheck>();
  /**
   * EMPTY-PAGE-1: a window that ended on an empty `before` page after a short page may have been cut by a node that
   * answered that page falsely empty, and committing to its newest would pass the unread rest for good. Returns true
   * when this read agrees with the previous read of the same window (same cursor, same signatures from the previous
   * newest down, nothing missing), or after MAX_EMPTY_PAGE_HOLDS disagreeing reads; otherwise records this read and
   * returns false (hold the cursor; the next poll re-reads the window, and per-leg dedup makes the re-pass idempotent).
   */
  private confirmWindow(slabAddress: string, until: string, sigs: { signature: string }[]): boolean {
    const prev = this.windowChecks.get(slabAddress);
    let holds = 1;
    if (prev && prev.until === until) {
      const idx = sigs.findIndex((s) => s.signature === prev.newest);
      const below = idx >= 0 ? sigs.slice(idx) : [];
      if (idx >= 0 && below.length === prev.seen.size && below.every((s) => prev.seen.has(s.signature))) {
        // Kept (as this read) until commitCursor clears it: a pass that then holds for another reason stays confirmed.
        this.windowChecks.set(slabAddress, { until, newest: sigs[0].signature, seen: new Set(sigs.map((s) => s.signature)), holds: prev.holds });
        return true;
      }
      holds = prev.holds + 1;
    }
    if (holds > MAX_EMPTY_PAGE_HOLDS) {
      logger.error("ALERT: signature window read differently on every poll (short pages ending on an empty before-page); committing the cursor, older signatures may be missed", { slabAddress, holds: prev?.holds, signatures: sigs.length });
      captureException(new Error(`trade poll window never read the same twice in ${MAX_EMPTY_PAGE_HOLDS} polls; cursor committed (slab ${slabAddress})`), { tags: { context: "trade-indexer-window-unconfirmed" }, extra: { slabAddress } });
      this.windowChecks.delete(slabAddress);
      return true;
    }
    this.windowChecks.set(slabAddress, { until, newest: sigs[0].signature, seen: new Set(sigs.map((s) => s.signature)), holds });
    if (holds > 1) logger.warn("signature window read differently from the previous poll; holding the cursor", { slabAddress: slabAddress.slice(0, 8), holds });
    return false;
  }
  private _running = false;
  private pollTimer: ReturnType<typeof setInterval> | null = null;
  /** signature -> 1: its matcher-context read already failed once (see CtxReadRetry). Bounded. */
  private ctxReadAttempts = new BoundedTtlMap<string, number>(10_000, 6 * 60 * 60 * 1000);
  /** signature -> polls held because the market account (lot_exp) was unreadable. Bounded by MAX_LOT_READ_HOLDS. */
  private lotReadAttempts = new BoundedTtlMap<string, number>(10_000, 6 * 60 * 60 * 1000);
  /** signature -> parsed transaction, shared by every slab whose window contains it (see TX_CACHE_MAX). */
  private txCache = new BoundedTtlMap<string, ParsedTransactionWithMeta>(TX_CACHE_MAX, TX_CACHE_TTL_MS);
  private rpcLimiter = new RpcLimiter({
    minIntervalMs: RPC_MIN_INTERVAL_MS,
    onRateLimited: (i) => logger.warn("RPC 429 on trade history read, backing off", i),
  });
  private hasBackfilled = false;
  private backfillAttempts = 0;
  /** In-flight guards: a backfill / poll pass already running is joined or skipped, never doubled. */
  private backfillInFlight: Promise<void> | null = null;
  private pollInFlight = false;

  start(): void {
    if (this._running) return;
    this._running = true;

    // Initial backfill after short delay to let discovery finish.
    if (STARTUP_BACKFILL_ENABLED) {
      setTimeout(() => this.backfill(), 5_000);
    } else {
      this.hasBackfilled = true;
    }

    // Start periodic polling
    this.pollTimer = setInterval(() => this.pollAllMarkets(), POLL_INTERVAL_MS);
    // Hung-RPC liveness: /health goes degraded if neither a market nor a pass finishes within the budget.
    loopLiveness.register(TRADE_POLL_LOOP, staleBudgetMs(POLL_INTERVAL_MS));

    logger.info("TradeIndexerPolling started (backup mode)", {
      intervalMs: POLL_INTERVAL_MS,
      startupBackfillEnabled: STARTUP_BACKFILL_ENABLED,
      maxSignatures: MAX_SIGNATURES,
      txBatchSize: TX_BATCH_SIZE,
    });
  }

  stop(): void {
    this._running = false;
    if (this.pollTimer) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }
    loopLiveness.unregister(TRADE_POLL_LOOP);
    logger.info("TradeIndexer stopped");
  }

  /**
   * Backfill: fetch recent trades for all known markets on startup
   */
  private backfill(): Promise<void> {
    if (this.hasBackfilled || !this._running) return Promise.resolve();
    // Re-entrancy guard. A full backfill walks every market (about 20 minutes with
    // ~200 markets at the old 1 s pause) but pollAllMarkets re-triggers it every POLL_INTERVAL_MS while `hasBackfilled` is
    // still false, which used to start a second, third and fourth full backfill on top of the first
    // after every deploy (each is one getSignaturesForAddress per market plus up to
    // BACKFILL_SIGNATURES getTransaction calls). Join the running one instead.
    if (this.backfillInFlight) return this.backfillInFlight;
    const run = this.runBackfill().finally(() => {
      this.backfillInFlight = null;
    });
    this.backfillInFlight = run;
    return run;
  }

  /**
   * Markets worth polling as a webhook backstop: not blocklisted, not flagged indexer_excluded
   * (permanently corrupt slabs the stats sweep already skips). Webhook delivery is unaffected.
   */
  private async pollTargets(): Promise<MarketRowLite[]> {
    const markets = await getMarketRowsCached();
    return markets.filter((m) => m.indexer_excluded !== true && !isBlockedSlab(m.slab_address));
  }

  private async runBackfill(): Promise<void> {
    try {
      const markets = await this.pollTargets();
      if (markets.length === 0) {
        // #111: do NOT mark backfill complete with no markets yet — discovery may still be
        // running on cold start. Return WITHOUT the flag so pollAllMarkets re-triggers backfill
        // once markets appear; otherwise pre-startup history is permanently missed.
        logger.info("No markets found for backfill yet — will retry next cycle");
        return;
      }

      logger.info("Starting trade backfill", { marketCount: markets.length });
      for (const market of markets) {
        if (!this._running) break;
        try {
          if (await this.indexTradesForSlab(market.slab_address, BACKFILL_SIGNATURES)) loopLiveness.beat(TRADE_POLL_LOOP);
        } catch (err) {
          logger.error("Backfill error", {
            slabAddress: market.slab_address.slice(0, 8),
            error: err instanceof Error ? err.message : err
          });
          captureException(err, {
            tags: {
              context: "trade-indexer-backfill",
              slabAddress: market.slab_address,
            },
          });
        }
      }
      this.hasBackfilled = true;
      logger.info("Trade backfill complete");
    } catch (err) {
      logger.error("Backfill failed", { error: err instanceof Error ? err.message : err });
      captureException(err, {
        tags: { context: "trade-indexer-backfill" },
      });
      // Retry with backoff, up to 3 attempts
      this.backfillAttempts++;
      if (this.backfillAttempts < 3 && this._running) {
        const delayMs = 10_000 * Math.pow(2, this.backfillAttempts); // 20s, 40s
        logger.info("Scheduling backfill retry", { attempt: this.backfillAttempts, delayMs });
        setTimeout(() => this.backfill(), delayMs);
      } else {
        this.hasBackfilled = true;
        logger.error("Backfill exhausted retries — pollAllMarkets will cover the gap");
      }
    }
  }

  /**
   * Poll all active markets for new trades
   */
  private async pollAllMarkets(): Promise<void> {
    if (!this._running) return;
    // A pass still running (slow RPC, or waiting on the startup backfill) must not be stacked on.
    if (this.pollInFlight) return;
    this.pollInFlight = true;
    try {
      await this.pollAllMarketsOnce();
    } finally {
      // No beat here: a pass that ended is not progress. A pass in which every market failed (RPC timing out at its
      // deadline, every read rejected) used to beat on the way out, so /health stayed ok forever while nothing was
      // indexed. Progress is beaten in pollAllMarketsOnce: per finished market, or a pass with nothing to poll.
      this.pollInFlight = false;
    }
  }

  private async pollAllMarketsOnce(): Promise<void> {

    // #111: re-trigger the startup backfill if it hasn't completed (market discovery may not
    // have populated markets when it first ran). backfill()'s own guard makes this a no-op once done.
    if (!this.hasBackfilled) {
      await this.backfill();
    }

    try {
      const markets = await this.pollTargets();
      // Nothing to poll (no markets yet, or all excluded) is a healthy pass, not a stall.
      if (markets.length === 0) loopLiveness.beat(TRADE_POLL_LOOP);
      for (const market of markets) {
        if (!this._running) break;
        try {
          if (await this.indexTradesForSlab(market.slab_address, MAX_SIGNATURES)) loopLiveness.beat(TRADE_POLL_LOOP);
        } catch (err) {
          logger.error("Poll error", { 
            slabAddress: market.slab_address.slice(0, 8),
            error: err instanceof Error ? err.message : err
          });
        }
      }
    } catch (err) {
      logger.error("Poll failed", { error: err instanceof Error ? err.message : err });
      captureException(err, {
        tags: { context: "trade-indexer-poll" },
      });
    }
  }

  /**
   * Debounce processing — cranks happen in batches, wait a bit
   * to collect all slabs before processing.
   *
   * Returns false when the RPC reads failed (the signature window, or a transaction batch), true otherwise. Only a
   * true counts as loop progress for /health: a pass whose reads all fail indexes nothing.
   */
  private async indexTradesForSlab(slabAddress: string, maxSigs = MAX_SIGNATURES): Promise<boolean> {
    // Per-call deadline (rpcDeadline.ts): a held call rejects instead of parking the pass behind pollInFlight.
    const rawConnection = deadlineConnection(getConnection());
    const connection = paceConnection(rawConnection, this.rpcLimiter);
    // The cache prefetch is best effort and makes ONE attempt (see prefetchMisses): paced, but no 429 retry.
    const prefetchConnection = paceConnection(rawConnection, this.rpcLimiter, 0);
    const slabPk = new PublicKey(slabAddress);
    const programIds = new Set(getProgramIds());

    // Fetch the signatures newer than this slab's cursor (newest-first). Without a cursor (first pass) this
    // is the newest maxSigs; with one, the window is paged until the cursor is reached.
    await this.loadDurableCursors();
    const lastSig = this.lastSignature.get(slabAddress) ?? this.holdAnchor.get(slabAddress);

    let signatures: Awaited<ReturnType<Connection["getSignaturesForAddress"]>>;
    let unconfirmed: boolean;
    try {
      ({ sigs: signatures, unconfirmed } = await fetchSignatureWindow(connection, slabPk, maxSigs, lastSig, slabAddress));
    } catch (err) {
      logger.warn("Failed to get signatures after retries", {
        slabAddress: slabAddress.slice(0, 8),
        error: err instanceof Error ? err.message : err,
      });
      return false;
    }

    if (signatures.length === 0) return true;
    // Whether the cursor may move to this window's newest as far as the window read goes (EMPTY-PAGE-1).
    const windowOk = !unconfirmed || lastSig === undefined || this.confirmWindow(slabAddress, lastSig, signatures);

    // #147: Do NOT advance the cursor here. We commit lastSignature only after
    // the entire batch is fetched and processed successfully. Advancing it before
    // getParsedTransactions means an RPC failure permanently skips those trades
    // (the cursor is already past them on the next poll).

    // Filter out errored transactions
    // getSignaturesForAddress is newest-first. Process OLDEST-first: a RebalanceReduce (tag 44) is
    // resolved against the trader's indexed fills, so every earlier transaction in this window must
    // be indexed before a later close is looked at (otherwise [sell 30, close 10] resolves the close
    // against the pre-sell position and writes the wrong side). The cursor still commits the newest
    // signature only after the whole window succeeded, and per-leg dedup makes a re-pass idempotent,
    // so the order does not change what is retried.
    const validSigs = signatures.filter(s => !s.err).map(s => s.signature).reverse();
    // Without a cursor the window is the newest `limit` signatures, so a held failed signature may have fallen out
    // of it: retry it first (oldest).
    const held = this.heldSigs.get(slabAddress);
    if (held) {
      const have = new Set(validSigs);
      validSigs.unshift(...[...held].filter((s) => s !== "?" && !have.has(s)));
    }
    if (validSigs.length === 0) {
      // No valid txs in this window but signatures were fetched — safe to advance (once the window read is confirmed).
      if (windowOk) await this.commitCursor(slabAddress, signatures[0].signature);
      return true;
    }

    let indexed = 0;
    let batchFailed = false;
    let holdCursor = false;
    const pass: PassState = { earlier: new Set<string>(), incomplete: false, pending: [], newCount: 0 }; // oldest-first: everything in `earlier` precedes the current tx

    const prefetchClean = await this.prefetchMisses(prefetchConnection, validSigs);

    // Fetch transactions in Helius-supported historical batches instead of
    // parallel single-tx calls. This reduces request bursts and avoids 429 loops.
    windowLoop:
    for (let i = 0; i < validSigs.length; i += TX_BATCH_SIZE) {
      const batch = validSigs.slice(i, i + TX_BATCH_SIZE);
      // X-1: isolate an unreadable (e.g. v1-version) transaction instead of letting one poisoned signature
      // hold this slab's cursor forever. Transient RPC failures still hold the cursor (#147).
      const fetched = await this.fetchBatchCached(connection, batch, prefetchClean);
      if (fetched.skipped.length > 0) {
        pass.incomplete = true; // an unreadable earlier tx may have changed a position unseen
        // Durable + loud: FULL signature and slab, counter, DB table (or JSONL fallback). Re-index from there.
        await recordSkippedSignatures(
          fetched.skipped.map((sk) => ({ signature: sk.signature, source: "trade-indexer" as const, slab: slabAddress, error: sk.error })),
        );
      }
      if (fetched.massSkip) breakerTracker.held(slabAddress);
      else if (!fetched.failed) breakerTracker.clear(slabAddress);
      if (fetched.massSkip) {
        logger.error("Mass-skip circuit breaker tripped: cursor held, nothing skipped (RPC or reader is broken, not a poison pill)", {
          slabAddress,
          skipped: fetched.massSkip.skipped,
          batch: fetched.massSkip.total,
        });
      }
      if (fetched.failed) {
        // #147: RPC failure — stop processing and do NOT advance the cursor.
        // The next poll will re-fetch from the same lastSignature and retry.
        logger.warn("getParsedTransactions failed — cursor not advanced, will retry next poll", {
          slabAddress: slabAddress.slice(0, 8),
          error: fetched.error instanceof Error ? fetched.error.message : fetched.error,
        });
        batchFailed = true;
        break;
      }
      const txs = fetched.txs;
      // One stored-legs query for the batch's transactions that can read stored legs (a fill or a tag 44 of
      // ours), not one per transaction. A batch of keeper cranks has none and costs no query; a transaction
      // missing from the map still falls back to its own lookup in processTransaction.
      const needStored = batch.filter((_, j) => txs[j] != null && mayReadStoredLegs(txs[j]!, programIds));
      if (needStored.length > 0) {
        // Read ahead: one query covers the next IN_CHUNK signatures of the window, kept for the later batches.
        if (!pass.stored || needStored.some((s) => !pass.stored!.has(s))) {
          const ahead = validSigs.slice(i, i + IN_CHUNK).filter((s) => !pass.stored?.has(s));
          const got = await fetchStoredLegsMany(ahead);
          if (got) { pass.stored = new Map([...(pass.stored ?? []), ...got]); pass.readsOk = (pass.readsOk ?? 0) + 1; }
          else pass.stored = null;
        }
      }

      const skippedNow = new Set(fetched.skipped.map((sk) => sk.signature));
      for (let j = 0; j < txs.length; j++) {
        const tx = txs[j];
        const sig = batch[j];
        if (!tx) {
          pass.incomplete = true;
          if (skippedNow.has(sig)) continue; // unreadable (poison), already recorded above
          // Listed as confirmed (err null) but read as null: the answering node does not have it yet. Moving the cursor
          // past it lost it for good (RPC fault replay, "nulltx": 74 of 247 fills), so hold the cursor and stop here
          // (oldest-first: nothing after it may be processed ahead of it), up to MAX_NULL_TX_HOLDS polls.
          const slabHolds = this.nullTxHolds.get(slabAddress) ?? new Map<string, number>();
          const holds = (slabHolds.get(sig) ?? 0) + 1;
          if (holds <= MAX_NULL_TX_HOLDS) {
            slabHolds.set(sig, holds);
            this.nullTxHolds.set(slabAddress, slabHolds);
            holdCursor = true;
            logger.warn("getParsedTransactions returned null for a confirmed signature; holding the cursor, retried next poll", { signature: sig.slice(0, 12), slabAddress: slabAddress.slice(0, 8), holds });
            break windowLoop;
          }
          if (holds === MAX_NULL_TX_HOLDS + 1) { // recorded once, then passed (not re-held) until it reads non-null or the slab commits
            slabHolds.set(sig, holds);
            logger.error("ALERT: confirmed signature still reads as null after MAX_NULL_TX_HOLDS polls; SKIPPING it, needs manual backfill", { signature: sig, slabAddress });
            await recordSkippedSignatures([{ signature: sig, source: "trade-indexer" as const, slab: slabAddress, error: `getParsedTransactions returned null ${MAX_NULL_TX_HOLDS}+ polls` }]);
            captureException(new Error(`confirmed signature ${sig} read as null ${MAX_NULL_TX_HOLDS}+ polls; skipped (slab ${slabAddress})`), { tags: { context: "trade-indexer-null-tx" }, extra: { slabAddress, signature: sig } });
          }
          continue;
        }
        this.nullTxHolds.get(slabAddress)?.delete(sig); // the count is of consecutive null polls

        try {
          await this.processTransaction(tx, sig, slabAddress, programIds, pass); // rows written are counted in pass.newCount
          pass.earlier.add(sig);
        } catch (err) {
          if (err instanceof CtxReadRetry) {
            // Transient matcher-context read failure: this signature must be retried, so the cursor
            // must not pass it, and NOTHING after it may be processed ahead of it (oldest-first
            // order: a tag 44 resolves against earlier fills). The next poll re-fetches the window,
            // skips stored legs, and (attempt recorded) falls back to the request size, which
            // cannot throw again, so the hold lasts at most one poll.
            holdCursor = true;
            logger.warn("matcher context read failed; holding the cursor, this signature is retried once on the next poll", { signature: sig.slice(0, 12), slabAddress: slabAddress.slice(0, 8) });
            break windowLoop;
          }
          // A throw in processTransaction (a failed direct write, or anything else) must not let the cursor pass this signature.
          markFailed(pass, sig);
          logger.warn("Failed to process transaction", {
            signature: sig.slice(0, 12),
            error: err instanceof Error ? err.message : err,
          });
        }
      }
    }

    // Queued fills are written before the cursor can move (and on every early exit, as each was before).
    await this.flushPending(pass);
    indexed += pass.newCount ?? 0;

    // #147: Only commit the cursor after the full batch is fetched and processed.
    // If any batch fetch failed we leave the cursor in place so the next poll retries.
    if (pass.writeFailed && !batchFailed && !holdCursor) {
      holdCursor = await this.holdAfterWriteFailure(slabAddress, pass);
    } else if (!pass.writeFailed && !batchFailed && !holdCursor) {
      this.writeHolds.delete(slabAddress);
      this.heldSigs.delete(slabAddress);
    }
    if (!batchFailed && !holdCursor && windowOk) {
      await this.commitCursor(slabAddress, signatures[0].signature);
      this.nullTxHolds.delete(slabAddress);
    } else if (!batchFailed && !holdCursor) {
      // Only the window read is unconfirmed: the pass itself succeeded, so no other hold state is touched.
      logger.debug("window ended on an empty before-page after a short page; cursor held until a second read agrees", { slabAddress: slabAddress.slice(0, 8) });
    } else {
      // Held without a saved cursor: pin the window's oldest signature so the retry pages from it (not just the newest page).
      if (!this.lastSignature.has(slabAddress) && !this.holdAnchor.has(slabAddress)) {
        // `until` is exclusive: the anchor itself would drop out of later windows, so it is held (re-added) explicitly.
        const oldest = signatures[signatures.length - 1];
        this.holdAnchor.set(slabAddress, oldest.signature);
        if (!oldest.err) this.heldSigs.set(slabAddress, new Set([...(this.heldSigs.get(slabAddress) ?? []), oldest.signature]));
      }
      // A pass that failed writes AND ended on a read hold: keep those signatures for the retry too.
      if (pass.writeFailed && (batchFailed || holdCursor) && pass.failedSigs) {
        this.heldSigs.set(slabAddress, new Set([...(this.heldSigs.get(slabAddress) ?? []), ...pass.failedSigs]));
      }
    }

    if (indexed > 0) {
      logger.info("Trades indexed", { count: indexed, slabAddress: slabAddress.slice(0, 8) });
    }
    return !batchFailed;
  }

  /**
   * Decide after a pass with failed writes. Returns true to hold the cursor (retry the same signatures next poll).
   * Database down (no write or read of the pass completed): hold, never skip, alert after a while. Database up: count each
   * failing signature, and skip only those that failed more than MAX_WRITE_HOLDS polls, with an alert naming them.
   */
  private async holdAfterWriteFailure(slabAddress: string, pass: PassState): Promise<boolean> {
    const now = Date.now();
    const failed = [...(pass.failedSigs ?? [])];
    const hold = this.writeHolds.get(slabAddress) ?? { since: now, lastAlertAt: 0, sigFails: new Map<string, number>() };
    // Writes work only when one succeeded in THIS pass. Reads answering is not proof (a write-only outage, e.g. a full
    // disk, fails every write while reads work), and neither is a write from an earlier pass. So a poison row on a quiet
    // slab (a retry pass that writes nothing) stays held, with the outage alert, until a new fill's write succeeds:
    // that can stall but never loses a row.
    const dbUp = (pass.writesOk ?? 0) > 0;
    const sigFails = new Map<string, number>();
    for (const sig of failed) sigFails.set(sig, (hold.sigFails.get(sig) ?? 0) + (dbUp ? 1 : 0));
    hold.sigFails = sigFails;
    if (dbUp) hold.since = now; // an outage is measured from its own start, not from earlier poison polls
    this.writeHolds.set(slabAddress, hold);
    // Already judged poison but its record did not land: still poison (the verdict was made with the database up), so the
    // record write is retried this pass even when no other write succeeded.
    const poison = failed.filter((sig) => (dbUp && (sigFails.get(sig) ?? 0) > MAX_WRITE_HOLDS) || hold.unrecorded?.has(sig));
    const retry = failed.filter((sig) => !poison.includes(sig));
    const slab = slabAddress.slice(0, 8);
    if (retry.length === 0) {
      const names = poison.slice(0, 20);
      // Skip only once the skip is on record. A failed record write (DB fault on skipped_signatures, no file sink) used to
      // pass the cursor anyway, losing the row with no record (DB fault replay L2, 4 of 4 runs): hold instead, retry next pass.
      const recorded = await recordSkippedSignatures(poison.map((sig) => ({ signature: sig, source: "trade-indexer" as const, slab: slabAddress, error: `fill write failed ${MAX_WRITE_HOLDS}+ polls (poison row)` })));
      if (recorded === false) {
        hold.unrecorded = new Set(poison);
        this.heldSigs.set(slabAddress, new Set(failed));
        // Rate-limited like the outage alert: a record that never lands (table missing, long outage) holds this slab until fixed.
        const sinceAlert = now - hold.lastAlertAt;
        if (hold.lastAlertAt === 0 || sinceAlert < 0 || sinceAlert >= WRITE_OUTAGE_REALERT_MS) {
          hold.lastAlertAt = now;
          logger.error("ALERT: poison row's skipped_signatures record did not land; cursor HELD (nothing skipped) until it does", { slabAddress: slab, failedSigs: names });
          captureException(new Error(`indexer poison row record failed to write; cursor held for signature(s) ${names.join(",")} (slab ${slabAddress})`), { tags: { context: "indexer-fill-write-poison-unrecorded" }, extra: { slabAddress, failedSigs: names } });
        }
        return true;
      }
      this.writeHolds.delete(slabAddress);
      this.heldSigs.delete(slabAddress);
      logger.error("ALERT: signature kept failing to write while other writes succeed (poison row); SKIPPING it, needs manual backfill", { slabAddress: slab, failedSigs: names });
      captureException(new Error(`indexer write failed ${MAX_WRITE_HOLDS}+ polls for signature(s) ${names.join(",")}; skipped (slab ${slabAddress})`), { tags: { context: "indexer-fill-write-poison" }, extra: { slabAddress, failedSigs: names } });
      return false;
    }
    this.heldSigs.set(slabAddress, new Set(failed)); // poison sigs stay held too until all are over the cap, so none is dropped unnamed
    logger.warn("fill write failed; holding the cursor so the same signatures are retried next poll", { slabAddress: slab, failedSigs: retry.slice(0, 20).map((x) => x.slice(0, 12)), dbUp });
    // A negative age (wall clock stepped back) counts as elapsed, so the alert is never silenced by a step.
    const outageAge = now - hold.since;
    const sinceAlert = now - hold.lastAlertAt;
    // Step back before any alert: restart the outage clock (alert at most ALERT_MS late). Step back after one: it is already a known long outage, so it is due.
    const stepped = outageAge < 0;
    if (stepped && hold.lastAlertAt === 0) hold.since = now;
    if (!dbUp && (stepped ? hold.lastAlertAt > 0 : outageAge >= WRITE_OUTAGE_ALERT_MS) && (sinceAlert < 0 || sinceAlert >= WRITE_OUTAGE_REALERT_MS)) {
      hold.lastAlertAt = now;
      if (stepped) hold.since = now;
      logger.error("ALERT: fill writes keep failing and nothing is being written (database down, or one bad row on a quiet slab?); cursor held, nothing skipped", { slabAddress: slab, sinceMs: now - hold.since, failedSigs: retry.slice(0, 20).map((x) => x.slice(0, 12)) });
      captureException(new Error(`indexer fill writes failing for ${Math.round((now - hold.since) / 1000)}s; cursor held (slab ${slabAddress})`), { tags: { context: "indexer-fill-write-outage" }, extra: { slabAddress, sinceMs: now - hold.since } });
    }
    return true;
  }

  /**
   * Warm the cache with this window's uncached signatures, packed into full TX_BATCH_SIZE batches. Once
   * other slabs have filled the cache, the few misses are spread thinly across the window, and without
   * this each window batch would cost its own round trip for one or two signatures. Best effort only: it
   * writes nothing except the cache, makes ONE attempt per call (no withRetry backoff), and stops at the
   * first batch that does not come back clean. Returns false in that case, and the window loop then
   * fetches every batch that still has a miss in full, exactly as without the cache (no misses-only step),
   * so an RPC brown-out or a poison pill costs at most one extra call, never a second retry cycle.
   */
  private async prefetchMisses(connection: Connection, sigs: string[]): Promise<boolean> {
    if (!TX_CACHE_ENABLED) return true;
    const misses = sigs.filter((s) => this.txCache.get(s) === undefined);
    // Nothing to pack: everything is cached, or the whole window is new and the loop's batches are already full.
    if (misses.length === 0 || misses.length === sigs.length) return true;
    for (let i = 0; i < misses.length; i += TX_BATCH_SIZE) {
      const chunk = misses.slice(i, i + TX_BATCH_SIZE);
      const r = await fetchParsedTxsTolerant<ParsedTransactionWithMeta>(connection, chunk, (fn) => fn());
      if (r.failed || r.skipped.length > 0) return false;
      r.txs.forEach((tx, j) => { if (tx) this.txCache.set(chunk[j], tx); });
    }
    return true;
  }

  /**
   * fetchParsedTxsTolerant for one batch, fetching only the signatures not already in the shared cache.
   * The result is the same as an uncached call: same order, same skip / failure / breaker outcome.
   * - All cached: no RPC call.
   * - Misses only (`partial`, i.e. the window's prefetch was clean): one tolerant fetch of the misses. Its
   *   transient failure holds the cursor as before.
   * - The mass-skip breaker judges a batch by its successfully fetched siblings, and cached siblings
   *   were not fetched in this call. So if the misses-only fetch trips the breaker, the whole batch is
   *   fetched again exactly as without the cache, and that result is returned.
   */
  private async fetchBatchCached(connection: Connection, batch: string[], partial: boolean): Promise<TolerantFetchResult<ParsedTransactionWithMeta>> {
    const retry = <R>(fn: () => Promise<R>, label: string) => withRetry(fn, { maxRetries: TX_FETCH_RETRIES, baseDelayMs: 1000, label });
    const fetchAndStore = async (sigs: string[]) => {
      const r = await fetchParsedTxsTolerant<ParsedTransactionWithMeta>(connection, sigs, retry);
      if (TX_CACHE_ENABLED && !r.failed) r.txs.forEach((tx, i) => { if (tx) this.txCache.set(sigs[i], tx); });
      return r;
    };
    if (!TX_CACHE_ENABLED) return fetchAndStore(batch);
    const cached = batch.map((s) => this.txCache.get(s) ?? null);
    const misses = batch.filter((_, i) => cached[i] === null);
    if (misses.length === 0) return { txs: cached, skipped: [], failed: false };
    if (!partial || misses.length === batch.length) return fetchAndStore(batch);
    const part = await fetchAndStore(misses);
    if (part.massSkip) return fetchAndStore(batch);
    if (part.failed) return { ...part, txs: batch.map(() => null) };
    let k = 0;
    return { txs: cached.map((tx) => tx ?? part.txs[k++] ?? null), skipped: part.skipped, failed: false };
  }

  /**
   * Write the queued fills in one upsert (known legs are skipped, as insertTradeRow's 23505 did), then run each new
   * row's side effects. If the batch call fails, fall back to one insert per row so a failure is logged and
   * marks the pass incomplete exactly like a failed single insert did.
   */
  private async flushPending(pass: PassState): Promise<void> {
    const queued = pass.pending;
    if (!queued || queued.length === 0) return;
    pass.pending = [];
    let written: Set<string> | null = null;
    try {
      written = new Set((await insertTradeRows(queued.map((q) => q.row))).map(tradeKey));
      pass.writesOk = (pass.writesOk ?? 0) + queued.length;
    } catch (err) {
      logger.warn("batched trade insert failed; writing the rows one by one", { count: queued.length, err: String(err) });
    }
    for (const q of queued) {
      let isNew: boolean;
      if (written) isNew = written.has(tradeKey(q.row));
      else {
        try {
          isNew = await insertTradeRow(q.row);
          pass.writesOk = (pass.writesOk ?? 0) + 1;
        } catch (err) {
          markFailed(pass, q.row.tx_signature);
          logger.warn("Failed to process transaction", { signature: q.row.tx_signature?.slice(0, 12), error: err instanceof Error ? err.message : err });
          continue;
        }
      }
      if (!isNew) continue;
      pass.newCount = (pass.newCount ?? 0) + 1;
      q.onNew();
    }
  }

  private async processTransaction(
    tx: ParsedTransactionWithMeta,
    signature: string,
    slabAddress: string,
    programIds: Set<string>,
    /**
     * Oldest-first pass state: signatures of this slab's window already indexed before this one, and
     * whether any earlier one could not be (failed / unreadable / skipped), which makes a tag 44 unresolvable.
     */
    pass: PassState = { earlier: new Set(), incomplete: false },
  ): Promise<boolean> {
    if (!tx.meta || tx.meta.err) return false;

    // v2.2 wrapper LOG events of this slab (fills / reductions / moves; strict frame attribution; VERSION-keyed). Best effort and
    // isolated: it never throws and never touches the trade path below.
    try {
      const v22 = await recordV22LogEvents({
        signature,
        err: tx.meta.err,
        logMessages: tx.meta.logMessages,
        wrapperInstructions: rawInstructionsFromParsedTx(tx as Parameters<typeof rawInstructionsFromParsedTx>[0], Array.from(programIds)),
        wrapperIds: programIds,
        slot: tx.slot,
        blockTimeSec: tx.blockTime ?? null,
        isKnownMarket: (slab) => slab === slabAddress,
      });
      // A failed v22_events write must hold the cursor like a failed trade write, else the events are lost for good. It is
      // bounded by the poison-row logic (holdAfterWriteFailure): after MAX_WRITE_HOLDS polls with other writes succeeding the
      // signature is skipped into skipped_signatures with an alert; with no writes succeeding it is held with an outage alert.
      if (v22.status === "write_failed") {
        // keepComplete: the trade path of this tx is unaffected, so later tag 44 closes stay resolvable.
        markFailed(pass, signature, { keepComplete: true });
        logger.warn("v22 log event write failed; holding the cursor so the signature is retried", { signature: signature.slice(0, 12) });
      } else {
        // Lag metric (GET /health/lag): this tx's v2.2 log events are written (or there were none).
        indexLag.record({ source: "poll", slot: typeof tx.slot === "number" ? tx.slot : null, blockTimeSec: typeof tx.blockTime === "number" ? tx.blockTime : null });
      }
    } catch (err) {
      logger.warn("v22 log events skipped for a transaction (trades unaffected)", { signature: signature.slice(0, 12), err: String(err) });
    }

    const message = tx.transaction.message;

    // Liquidation markers (crank action=1) for the slab being polled. No size/price/side;
    // excluded from volume/candles. leg_index offset (1000+) keeps clear of fill legs.
    const liqs = parsePercolatorLiquidations(tx, signature, Array.from(programIds))
      .filter((l) => l.slabAddress === slabAddress);
    for (const [i, liq] of liqs.entries()) {
      try {
        await insertTradeRow({
          slab_address: liq.slabAddress,
          trader: liq.portfolio,
          side: null,
          size: null,
          price: null,
          fee: 0,
          tx_signature: signature,
          asset_index: liq.assetIndex,
          leg_index: 1000 + i,
          is_liquidation: true,
        });
        pass.writesOk = (pass.writesOk ?? 0) + 1;
      } catch (err) {
        markFailed(pass, signature);
        logger.warn("liquidation insert failed", { signature: signature.slice(0, 12), err: String(err) });
      }
    }

    // leg_index is the fill's position among ALL fills in the tx (every trade
    // instruction and every batch leg, 0-based) — the scheme webhook.ts (`fillSeq`)
    // and EventStreamService (index into the flattened parsePercolatorFills result)
    // already use. The dedup key (tx_signature, asset_index, leg_index) is shared
    // by all three paths, so this path must walk EVERY trade instruction and number
    // the same way: the playground sends an order larger than the matcher's
    // per-fill cap as several single-leg TradeCpi instructions in ONE tx.
    let fillSeq = 0;
    let insertedAny = false;
    // (trader|slab|asset) positions already touched by an earlier fill or tag 44 in this tx: a tag 44
    // after one of them starts from a position this indexer cannot see (the earlier fill is not in the
    // table yet, and a clipped earlier reduce has an unknown size), so it is not resolved.
    const touched = new Set<string>();
    // Rows already stored for this tx, read once and only if a fill needs it (F2 + old-numbering check).
    let stored: StoredLeg[] | null | undefined;
    // Batched rows are prefetched only for txs where mayReadStoredLegs() is true; a getStored() call added outside the
    // top-level trade / tag 44 path must widen that predicate too (otherwise it silently falls back to one query per tx).
    const getStored = async (): Promise<StoredLeg[] | null> => {
      if (stored === undefined) {
        stored = pass.stored?.get(signature) ?? (await fetchStoredLegs(signature));
        if (stored) pass.readsOk = (pass.readsOk ?? 0) + 1;
      }
      return stored;
    };
    // Write a fill now (no pass queue) or queue it for the window's batched upsert; `onNew` runs only for a row
    // that was really written (not a duplicate leg).
    const writeFill = async (row: IndexerTradeRow, onNew: () => void): Promise<void> => {
      if (!pass.pending) {
        let isNew: boolean;
        try {
          isNew = await insertTradeRow(row);
          pass.writesOk = (pass.writesOk ?? 0) + 1;
        } catch (err) {
          markFailed(pass, signature); // hold the cursor; the throw still aborts this tx (the caller logs it and holds too)
          throw err;
        }
        if (isNew) onNew();
        return;
      }
      pass.pending.push({ row, onNew });
      if (pass.pending.length >= FLUSH_AT) await this.flushPending(pass);
    };
    // Leg numbers of this tx's tag 44s (their own inferred rows are not TradeCpi fills), by a dry walk
    // of the same numbering the loop below uses.
    const reduceLegs = new Set<number>();
    {
      let seq = 0;
      for (const ix of message.instructions) {
        if ("parsed" in ix || !programIds.has(ix.programId.toBase58())) continue;
        const d = decodeBase58(ix.data);
        if (!d || d.length < 1) continue;
        if (isRebalanceReduceTag(d[0])) { if (decodeRebalanceReduce(d)) reduceLegs.add(seq++); continue; }
        const { data: dd } = unwrapEvictAndTradeIx(d, ix.accounts); // v2.2 tag 119 holds a TradeCpi's slot in the numbering
        if (!TRADE_TAGS.has(dd[0])) continue;
        seq += (dd[0] === IX_TAG.BatchTradeNoCpi || dd[0] === IX_TAG.BatchTradeCpi) ? decodeV18BatchLegs(dd[0], dd).length : decodeV18SingleFill(dd[0], dd) ? 1 : 0;
      }
    }
    // Occurrence rank of identical fills in this tx (a split order is identical legs).
    const identSeen = new Map<string, number>();
    const ordinalOf = (slab: string, asset: number, trader: string, side: string, size: string): number => {
      const k = `${slab}|${asset}|${trader}|${side}|${size}`;
      const n = (identSeen.get(k) ?? 0) + 1;
      identSeen.set(k, n);
      return n;
    };
    // Rank among this tx's TradeCpi legs of the same (slab, asset, trader, side), size-independent.
    const cpiSeen = new Map<string, number>();
    const cpiOrdinalOf = (slab: string, asset: number, trader: string, side: string): number => {
      const k = `${slab}|${asset}|${trader}|${side}`;
      const n = (cpiSeen.get(k) ?? 0) + 1;
      cpiSeen.set(k, n);
      return n;
    };
    // No transaction-level "already indexed?" gate: tradeExistsBySignature filters on
    // (signature, network) only, so after ONE leg is written (by any path, or by an
    // earlier pass that then threw on a later leg) it would hide every remaining leg
    // for good — the cursor advances past the tx. Dedup is per leg instead, via the
    // unique index (tx_signature, asset_index, leg_index): insertTradeRow swallows
    // 23505 and reports whether the row was new. Same model as the webhook batch path.
    //
    // Fallback price (slab read) resolved lazily, ONCE per transaction, shared by
    // every leg and instruction that lacks a wire exec_price. A tx that is already
    // fully indexed therefore costs at most one slab read, not one per leg.
    // #221: per ASSET. This is a LATEST-state read of the asset's booked effective_price (the poll
    // path has no tx post-state), so it is APPROXIMATE: it drifts with oracle pushes. Used only
    // where there is no matcher CPI to read the exact price from (tag 44, TradeNoCpi without a price).
    const fallbackPriceByAsset = new Map<number, number>();
    const resolveFallbackPrice = async (assetIndex: number): Promise<number> => {
      let price = fallbackPriceByAsset.get(assetIndex);
      if (price === undefined) {
        price = this.extractPriceFromLogs(tx);
        if (price === 0) {
          price = await this.readMarkPriceFromSlab(deadlineConnection(getConnection()), slabAddress, assetIndex);
        }
        fallbackPriceByAsset.set(assetIndex, price);
      }
      return price;
    };

    // TradeCpi / BatchTradeCpi: the instruction carries the REQUESTED size; the executed size and
    // the booked price come from the matcher call (see parsers/matcherFill.ts). Reader is only
    // used when a fill needs the matcher context account.
    // Context reads: 2 s per call. A transport error is REPORTED the first time (the signature is
    // retried on the next pass, cursor held) because a size written after a transient failure is
    // permanent (unique index); the retry then falls back to the post-clip request size.
    const readMatcherContext = makeMatcherContextReader(() => getConnection(), tx.slot);
    const onReadError: "report" | "fallback" = (this.ctxReadAttempts.get(signature) ?? 0) >= 1 ? "fallback" : "report";
    let retryNeeded = false;
    const returnDataRaw = (tx.meta as { returnData?: unknown }).returnData as { programId?: unknown; data?: unknown } | null | undefined;
    const returnData = returnDataRaw && Array.isArray(returnDataRaw.data) && typeof returnDataRaw.data[0] === "string"
      ? { programId: String(returnDataRaw.programId), data: Uint8Array.from(Buffer.from(returnDataRaw.data[0], "base64")) }
      : null;
    const unverified: string[] = [];
    // An unreadable market account (temporary RPC failure) must not skip the fill for good: hold the cursor like a
    // matcher-context read error (all-or-nothing per tx; later legs are not written, so the stored-count dedup cannot
    // mistake the unwritten leg for stored). Bounded so a market that no longer exists cannot pin the cursor forever.
    let lotReadFailed = false;
    const holdForLotExp = (): boolean => {
      if ((this.lotReadAttempts.get(signature) ?? 0) >= MAX_LOT_READ_HOLDS) return false;
      retryNeeded = true; lotReadFailed = true;
      return true;
    };

    for (const [ixIdx, ix] of message.instructions.entries()) {
      // Skip parsed instructions (system, token, etc.)
      if ("parsed" in ix) continue;

      // Check if this instruction is for one of our programs
      const programId = ix.programId.toBase58();
      if (!programIds.has(programId)) continue;

      // Decode instruction tag from data
      const rawData = decodeBase58(ix.data);
      if (!rawData || rawData.length < 1) continue;
      // v2.2 EvictAndTradeCpi (119) = TradeCpi behind one prepended victim account. Normalise it to the TradeCpi it
      // wraps so it takes the SAME per-tx leg number (fillSeq) and per-leg dedup as every other fill, on every path.
      const { data, accounts: ixAccounts } = unwrapEvictAndTradeIx(rawData, ix.accounts);

      const tag = data[0];

      // RebalanceReduce (tag 44): how a position is closed while the asset is ADL
      // reduce-only. Not a TRADE_TAG (no counterparty, no side on the wire), but it is
      // the trader's close and must land in their history like a TradeCpi close.
      // It takes a slot in the tx-wide fill numbering (same counter as every other fill,
      // and the same slot webhook.ts / parsePercolatorFills give it), so a tag 44 and a
      // TradeCpi in one transaction can never share (tx_signature, asset_index, leg_index).
      if (isRebalanceReduceTag(tag)) {
        const reduce = decodeRebalanceReduce(data);
        if (!reduce) continue; // malformed / reduce_q 0: the program rejects it, no fill
        const legIndex = fillSeq++;
        const trader = ix.accounts[0]?.toBase58();
        if (ix.accounts[REBALANCE_REDUCE_MARKET_ACCOUNT_IDX]?.toBase58() !== slabAddress || !trader) continue;
        // NOT `return`: later instructions (other trades, a second tag 44 on another asset) still count.
        // F2: already stored (webhook redelivery, startup backfill)? Then do not resolve it again:
        // later rows would make it look "not provably earlier" and it would be reported as missing.
        if (reduceAlreadyStored(await getStored(), { slab: slabAddress, assetIndex: reduce.assetIndex, legIndex, trader, reduceQ: reduce.reduceQ })) continue;
        const reduceKey = `${trader}|${slabAddress}|${reduce.assetIndex}`;
        await this.flushPending(pass); // the resolution reads the fills of the earlier transactions of this window
        const resolution = await resolveRebalanceReduce({
          trader,
          slabAddress,
          assetIndex: reduce.assetIndex,
          reduceQ: reduce.reduceQ,
          signature,
          txTimeSec: tx.blockTime ?? null,
          repeatInTx: touched.has(reduceKey),
          earlierSignatures: pass.earlier,
          earlierIncomplete: pass.incomplete,
        });
        touched.add(reduceKey);
        if (!resolution.ok) {
          // Never a warn-only miss: durable + loud + retryable (skipped_signatures, #212).
          await recordSkippedSignatures([{ signature, source: "trade-indexer", slab: slabAddress, error: resolution.reason }]);
          continue;
        }
        const price = await resolveFallbackPrice(reduce.assetIndex); // tag 44: no matcher CPI, effective_price is its only exact source
        // The engine charges no trading fee on tag 44.
        await writeFill({
          slab_address: slabAddress,
          trader,
          side: resolution.side,
          size: resolution.sizeValue.toString(),
          price,
          fee: 0,
          tx_signature: signature,
          asset_index: reduce.assetIndex,
          leg_index: legIndex,
        }, () => { // runs only for a row really written (a duplicate leg: no event, no count)
          eventBus.publish("trade.executed", slabAddress, { signature, trader, side: resolution.side, size: resolution.sizeValue.toString() });
          insertedAny = true;
        });
        continue;
      }

      if (!TRADE_TAGS.has(tag)) continue;

      // v18 single-fill / batch-fill decode lives in percolatorTxParser.ts
      // (decodeV18SingleFill / decodeV18BatchLegs) — see that file for the
      // exact byte layout. TradeNoCpi and TradeCpi have DIFFERENT single-fill
      // layouts in v18 (unlike v17, where they matched).
      const isBatch = (tag === IX_TAG.BatchTradeNoCpi || tag === IX_TAG.BatchTradeCpi);

      // Desync fix 6: verify this instruction is for the slab we're polling.
      // For TradeNoCpi/BatchTradeNoCpi: market is at accounts[2].
      // For TradeCpi/BatchTradeCpi: market is at accounts[1].
      // Without this guard, a batch tx touching multiple slabs would double-index
      // fills under the wrong slab.
      const isNoCpiTag = (tag === IX_TAG.TradeNoCpi || tag === IX_TAG.BatchTradeNoCpi);
      const marketAccountIdx = isNoCpiTag ? 2 : 1;
      const ixMarket = ixAccounts[marketAccountIdx]?.toBase58();
      if (ixMarket && ixMarket !== slabAddress) {
        // Not ours to write, but the other paths still number these fills.
        fillSeq += isBatch ? decodeV18BatchLegs(tag, data).length : decodeV18SingleFill(tag, data) ? 1 : 0;
        continue;
      }

      if (isBatch) {
        const legs = decodeV18BatchLegs(tag, data);
        if (legs.length === 0) continue;

        const traderKey = ixAccounts[0];
        if (!traderKey) continue;
        const trader = traderKey.toBase58();

        const base58PubkeyRegex = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;
        const base58SigRegex = /^[1-9A-HJ-NP-Za-km-z]{64,88}$/;
        if (!base58PubkeyRegex.test(trader) || !base58SigRegex.test(signature)) return false;

        // H2/H3: each leg is deduped per-leg by 23505 (see above), never per tx.

        // S3 audit 2026-10-17: a BatchTradeNoCpi leg's wire exec_price is caller-chosen and NOT the
        // booked price (the wrapper books every fill at the asset's effective_price, F-TRADENOCPI-FEE;
        // its own fill event marks exec_price `quoted_price_e6`, untrusted). Price every leg from the
        // asset's effective_price instead, like the CPI and event-stream paths.
        const resolvePrice = async (leg: (typeof legs)[number]): Promise<number> => resolveFallbackPrice(leg.assetIndex);

        const i128Max = (1n << 127n) - 1n;

        const batchCpi = tag === IX_TAG.BatchTradeCpi ? cpiEvidenceFromParsed(ix, ixIdx, tx.meta.innerInstructions as any, returnData, true, ixAccounts) : null;

        for (const leg of legs) {
          // Consume the leg number BEFORE any skip so later legs keep the tx-wide numbering.
          const legIndex = fillSeq++;
          if (leg.sizeValue > i128Max) continue;
          touched.add(`${trader}|${slabAddress}|${leg.assetIndex}`);
          // Already stored (same leg, or this fill under the old per-instruction numbering)? Skip it
          // before any price read; the insert's own dedup stays the backstop if this lookup failed.
          if (batchCpi) {
            if (cpiFillAlreadyStored(await getStored(), { slab: slabAddress, assetIndex: leg.assetIndex, legIndex, trader, side: leg.side, ordinal: cpiOrdinalOf(slabAddress, leg.assetIndex, trader, leg.side) }, reduceLegs)) continue;
          } else {
            const ordinal = ordinalOf(slabAddress, leg.assetIndex, trader, leg.side, leg.sizeValue.toString());
            if (fillAlreadyStored(await getStored(), { slab: slabAddress, assetIndex: leg.assetIndex, legIndex, trader, side: leg.side, size: leg.sizeValue.toString(), ordinal }, reduceLegs)) continue;
          }
          let legSize = leg.sizeValue;
          let sizeProvenance: TradeSizeProvenance = "legacy_unverified";
          let price: number | undefined;
          if (batchCpi) {
            // All-or-nothing per transaction: once one leg needs a retry, write none of its later
            // legs in this pass (their stored-leg rank would make the retry drop the unwritten leg).
            if (retryNeeded) continue;
            const r = await resolveCpiLeg({ evidence: batchCpi, assetIndex: leg.assetIndex, side: leg.side, wireSizeAbs: leg.sizeValue, legPos: leg.legIndex, readContext: readMatcherContext, onReadError, signature });
            if (r.kind === "read-error") { retryNeeded = true; continue; }
            if (r.kind === "skip") {
              if (r.reason !== "zero-fill") unverified.push(`${r.reason}: ${r.detail}`);
              continue;
            }
            if (r.kind === "fill") {
              const lot = await this.lotExpForCpi(slabAddress, leg.assetIndex);
              if (lot === null) { if (holdForLotExp()) continue; unverified.push("lot_exp unreadable: market account not read (retries exhausted)"); continue; }
              legSize = r.sizeValue;
              sizeProvenance = r.exact ? "matcher_exact" : "matcher_request_upper_bound";
              price = perTokenPrice(r.priceE6, lot);
              if (!r.exact) logger.debug("TradeCpi executed size unverified: wrote the matcher-requested size (upper bound)", { signature: signature.slice(0, 12) });
            } // "legacy": wire size + the existing price logic, exactly as before this parser
          }
          if (price === undefined) price = await resolvePrice(leg);
          const fee = computeFeeUsd(legSize, perLotPrice(price, cachedLotExp(slabAddress, leg.assetIndex)), leg.feeBps);

          const legSizeStr = legSize.toString();
          await writeFill({
            slab_address: slabAddress,
            trader,
            side: leg.side,
            size: legSizeStr,
            size_provenance: sizeProvenance,
            price,
            fee,
            tx_signature: signature,
            asset_index: leg.assetIndex,
            leg_index: legIndex,
          }, () => { // runs only for a row really written (a duplicate leg: no event, no count)
            eventBus.publish("trade.executed", slabAddress, { signature, trader, side: leg.side, size: legSizeStr });
            insertedAny = true;
          });
        }
        continue;
      }

      // Single-fill (TradeNoCpi=6 / TradeCpi=10) — see decodeV18SingleFill for the
      // v18 byte layout (the two tags have DIFFERENT offsets in v18).
      const decoded = decodeV18SingleFill(tag, data);
      if (!decoded) continue;
      let { sizeValue } = decoded;
      let sizeProvenance: TradeSizeProvenance = "legacy_unverified";
      const { side } = decoded;
      const legIndex = fillSeq++;

      // Determine trader from account keys
      const traderKey = ixAccounts[0];
      if (!traderKey) continue;
      const trader = traderKey.toBase58();
      touched.add(`${trader}|${slabAddress}|${decoded.assetIndex}`);
      {
        if (tag === IX_TAG.TradeCpi) {
          if (cpiFillAlreadyStored(await getStored(), { slab: slabAddress, assetIndex: decoded.assetIndex, legIndex, trader, side, ordinal: cpiOrdinalOf(slabAddress, decoded.assetIndex, trader, side) }, reduceLegs)) continue;
        } else {
          const ordinal = ordinalOf(slabAddress, decoded.assetIndex, trader, side, sizeValue.toString());
          if (fillAlreadyStored(await getStored(), { slab: slabAddress, assetIndex: decoded.assetIndex, legIndex, trader, side, size: sizeValue.toString(), ordinal }, reduceLegs)) continue;
        }
      }

      // S3 audit 2026-10-17: TradeNoCpi's wire exec_price is chosen by the two signers and is NOT the
      // booked price (the wrapper books at the asset's effective_price, F-TRADENOCPI-FEE). It is never
      // used as the trade price: NoCpi falls through to the effective_price read below.
      let price: number | undefined;
      if (tag === IX_TAG.TradeCpi) {
        if (retryNeeded) continue; // all-or-nothing per transaction (see the batch branch)
        // #213/#221: executed size + booked price from the matcher call, never the request/mark.
        const r = await resolveCpiLeg({
          evidence: cpiEvidenceFromParsed(ix, ixIdx, tx.meta.innerInstructions as any, returnData, false, ixAccounts),
          assetIndex: decoded.assetIndex, side, wireSizeAbs: sizeValue, legPos: 0, readContext: readMatcherContext, onReadError, signature,
        });
        if (r.kind === "read-error") { retryNeeded = true; continue; }
        if (r.kind === "skip") {
          if (r.reason !== "zero-fill") unverified.push(`${r.reason}: ${r.detail}`);
          continue; // zero fill: no row (the leg number is already consumed)
        }
        if (r.kind === "fill") {
          const lot = await this.lotExpForCpi(slabAddress, decoded.assetIndex);
          if (lot === null) { if (holdForLotExp()) continue; unverified.push("lot_exp unreadable: market account not read (retries exhausted)"); continue; }
          sizeValue = r.sizeValue;
          sizeProvenance = r.exact ? "matcher_exact" : "matcher_request_upper_bound";
          price = perTokenPrice(r.priceE6, lot);
          if (!r.exact) logger.debug("TradeCpi executed size unverified: wrote the matcher-requested size (upper bound)", { signature: signature.slice(0, 12) });
        } // "legacy": wire size + the existing price logic, exactly as before this parser
      }
      if (price === undefined) price = await resolveFallbackPrice(decoded.assetIndex);
      const fee = computeFeeUsd(sizeValue, perLotPrice(price, cachedLotExp(slabAddress, decoded.assetIndex)), decoded.feeBps);

      // Validate inputs
      const base58PubkeyRegex = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;
      const base58SigRegex = /^[1-9A-HJ-NP-Za-km-z]{64,88}$/;
      
      if (!base58PubkeyRegex.test(trader)) {
        logger.warn("Invalid trader pubkey format", { trader: trader.slice(0, 12) });
        continue; // this leg only — `return` would silently drop the legs after it
      }
      
      if (!base58SigRegex.test(signature)) {
        logger.warn("Invalid signature format", { signature: signature.slice(0, 12) });
        return false;
      }
      
      // Validate size is within i128 range
      const i128Max = (1n << 127n) - 1n;
      if (sizeValue > i128Max) {
        logger.warn("Trade size out of i128 range", { sizeValue: sizeValue.toString().slice(0, 30) });
        continue; // this leg only — `return` would silently drop the legs after it
      }

      const sizeStr = sizeValue.toString();
      await writeFill({
        slab_address: slabAddress,
        trader,
        side,
        size: sizeStr,
        size_provenance: sizeProvenance,
        price,
        fee,
        tx_signature: signature,
        asset_index: decoded.assetIndex,
        leg_index: legIndex,
      }, () => { // runs only for a row really written (a duplicate leg: no event, no count)
        eventBus.publish("trade.executed", slabAddress, { signature, trader, side, size: sizeStr });
        insertedAny = true;
      });
    }

    if (unverified.length > 0) {
      // Fill not decodable (or strict policy): nothing written, signature kept for re-index.
      await recordSkippedSignatures([{ signature, source: "trade-indexer", slab: slabAddress, error: `TradeCpi ${unverified[0]}`.slice(0, 480) }]);
    }
    if (retryNeeded) {
      // Transport failure reading the matcher context: do not write a size that can never be
      // corrected. Hold the cursor; the next pass re-reads (stored legs are skipped), then falls back.
      if (lotReadFailed) this.lotReadAttempts.set(signature, (this.lotReadAttempts.get(signature) ?? 0) + 1);
      else this.ctxReadAttempts.set(signature, 1);
      throw new CtxReadRetry(signature);
    }
    this.ctxReadAttempts.delete(signature);
    this.lotReadAttempts.delete(signature);
    return insertedAny;
  }

  /**
   * Deliberately neutered: always returns 0 so the caller falls through to
   * `readMarkPriceFromSlab()`.
   *
   * The previous fuzzy regex scraped ANY integer in [1_000, 1e12] from `Program log:`
   * lines and treated it as `price_e6`. Percolator emits log lines via
   * `sol_log_64(idx, price, 0, 0, 0)` — a format that carries MULTIPLE hex numbers —
   * and on most non-liquidation txs the parser picked the wrong one, writing e.g.
   * $13.15 as the price of real SOL trades at ~$84. See 2026-04-20 parser overhaul.
   *
   * The correct source of truth for a Hyperp fill is the slab's `mark_price_e6`
   * at the tx slot; we route every price request through `readMarkPriceFromSlab`.
   */
  private extractPriceFromLogs(_tx: ParsedTransactionWithMeta): number {
    return 0;
  }

  /**
   * Fallback: read mark_price_e6 from the slab account's on-chain state.
   * This gives the current mark price (close to execution price for recent trades).
   *
   * Desync fix (finding 9 / TradeIndexer path): v17 accounts read the asset's own oracle-profile
   * mark_ewma_e6 (readAssetMarkEwmaE6), not WrapperConfigV17.mark_ewma_e6 @248, which is asset 0's.
   * detectSlabLayout returns null for v17 account sizes — do not use it for v17.
   */
  /** lot_exp for pricing a CPI fill: cache, else one slab read (primes the cache); null = unreadable, skip + retry. */
  private lotExpForCpi(slabAddress: string, assetIndex: number): Promise<number | null> {
    return resolveLotExp(slabAddress, assetIndex, async () => {
      const info = await withRetry(
        () => deadlineConnection(getConnection()).getAccountInfo(new PublicKey(slabAddress)),
        { maxRetries: 3, baseDelayMs: 1000, label: `getAccountInfo(${slabAddress.slice(0, 8)})` },
      );
      return info?.data ? new Uint8Array(info.data) : null;
    });
  }

  private async readMarkPriceFromSlab(connection: Connection, slabAddress: string, assetIndex: number): Promise<number> {
    try {
      const info = await withRetry(
        () => connection.getAccountInfo(new PublicKey(slabAddress)),
        {
          maxRetries: 3,
          baseDelayMs: 1000,
          label: `getAccountInfo(${slabAddress.slice(0, 8)})`,
        }
      );
      if (!info?.data) return 0;

      const rawData = new Uint8Array(info.data);

      // #221: the asset's booked effective_price (v18); the mark EWMA below is only the fallback.
      const effectiveE6 = readAssetEffectivePriceE6(rawData, assetIndex);
      if (effectiveE6 !== null) {
        noteLotExps(slabAddress, rawData);
        return perTokenPrice(effectiveE6, lotExpOfSlabData(rawData, assetIndex)); // per-token: the engine price is per 10^lot_exp units
      }

      // v17 path: THIS asset's oracle-profile mark_ewma_e6 (the wrapper config one is asset 0's)
      if (hasWrapperMagic(rawData)) {
        try {
          const markEwmaE6 = readAssetMarkEwmaE6(rawData, assetIndex, "TradeIndexer.readMarkPriceFromSlab") ?? 0n;
          if (markEwmaE6 > 0n && markEwmaE6 < 1_000_000_000_000n) {
            // The EWMA is per lot like effective_price: scale it the same way (lot 0: / 1e6, unchanged).
            noteLotExps(slabAddress, rawData);
            return perTokenPrice(markEwmaE6, lotExpOfSlabData(rawData, assetIndex));
          }
        } catch (err) {
          // Unknown VERSION is loud (per market); the fill is skipped, never guessed.
          reportUnknownLayout(slabAddress, err, "TradeIndexer.readMarkPriceFromSlab");
        }
        return 0;
      }

      // v12 path: Auto-detect V0 vs V1 layout from the actual slab data length.
      // V0 (deployed devnet): ENGINE_OFF=480, no mark_price field (engineMarkPriceOff=-1).
      // V1 (future upgrade): ENGINE_OFF=640, mark_price at +400.
      const layout = detectSlabLayout(info.data.length);
      if (!layout || layout.engineMarkPriceOff < 0) return 0; // V0 has no mark_price

      const off = layout.engineOff + layout.engineMarkPriceOff;
      if (info.data.length < off + 8) return 0;

      const dv = new DataView(info.data.buffer, info.data.byteOffset, info.data.byteLength);
      const markPriceE6 = dv.getBigUint64(off, true);

      if (markPriceE6 > 0n && markPriceE6 < 1_000_000_000_000n) {
        return Number(markPriceE6) / 1_000_000;
      }
    } catch (err) {
      logger.warn("Failed to read mark price from slab", {
        slabAddress: slabAddress.slice(0, 8),
        error: err instanceof Error ? err.message : err,
      });
    }
    return 0;
  }

  /**
   * #153 — NEUTERED: always returns 0.
   *
   * The previous implementation derived `trades.fee` from the trader's net
   * native-SOL balance delta (pre/post balances at the trader's account index).
   * In a trade tx the trader's SOL delta is dominated by collateral/margin
   * movement and the Solana network fee — not the protocol fee — so `trades.fee`
   * was being populated with collateral movements for sub-1-SOL moves, and
   * genuine protocol fees ≥ 1 SOL were silently dropped to `0`.
   *
   * Following the same precedent as webhook.ts #153 / extractFeeFromTransfers,
   * we return `0` until the absolute fee can be sourced from the fee-vault
   * balance delta or a verified program event.
   *
   * @param _tx     Parsed transaction (unused after neuter).
   * @param _trader Trader public key (unused after neuter).
   * @returns Always 0.
   */
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  private extractFeeFromBalances(_tx: ParsedTransactionWithMeta, _trader: string): number {
    return 0;
  }
}

/**
 * True when processTransaction may read this transaction's stored legs: some top-level instruction of
 * ours is a trade tag (after unwrapping tag 119) or a tag 44. A superset of where getStored() is called.
 */
export function mayReadStoredLegs(tx: ParsedTransactionWithMeta, programIds: Set<string>): boolean {
  if (!tx.meta || tx.meta.err) return false;
  for (const ix of tx.transaction.message.instructions) {
    if ("parsed" in ix || !programIds.has(ix.programId.toBase58())) continue;
    const raw = decodeBase58(ix.data);
    if (!raw || raw.length < 1) continue;
    const tag = unwrapEvictAndTradeIx(raw, ix.accounts).data[0];
    if (TRADE_TAGS.has(tag) || isRebalanceReduceTag(tag)) return true;
  }
  return false;
}
