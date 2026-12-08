/**
 * Public indexer lag metric.
 *
 * "Lag" here is measured, not guessed: every transaction the indexer finishes (webhook delivery, Atlas websocket, RPC poll)
 * reports its slot and block time here. We keep
 *   - the highest slot indexed and when (so "no traffic" is visible as an age, not as a fake lag),
 *   - the ingest delay of each tx (indexed-at minus block time) in a bounded ring per source, as p50 / p95 / max,
 *   - and, on request, the chain's current slot (single-flight and TTL-cached so a flood of GETs costs one RPC call per window).
 * Nothing here is secret: slots, counts and milliseconds only.
 */

export type LagSource = "webhook" | "stream" | "poll";

export interface LagRecord {
  source: LagSource;
  slot: number | null;
  /** Block time in unix seconds, when the source knows it. */
  blockTimeSec: number | null;
}

export interface SourceLag {
  /** Transactions in the window (<= ring size). */
  n: number;
  p50Ms: number | null;
  p95Ms: number | null;
  maxMs: number | null;
  lastIndexedAgeMs: number | null;
}

export interface LagSnapshot {
  lastIndexedSlot: number | null;
  /** ms since the indexer last finished any transaction; null before the first. */
  lastIndexedAgeMs: number | null;
  /** Chain slot from the cached probe; null if it could not be read. */
  chainSlot: number | null;
  /** chainSlot - lastIndexedSlot, floored at 0. Only meaningful while transactions are flowing: read it with lastIndexedAgeMs. */
  slotsBehind: number | null;
  /** Ingest delay of the most recent transactions across all sources. */
  ingestDelay: { n: number; p50Ms: number | null; p95Ms: number | null; maxMs: number | null };
  bySource: Record<LagSource, SourceLag>;
}

const RING = 200;
const SOURCES: LagSource[] = ["webhook", "stream", "poll"];

function pct(sorted: number[], q: number): number | null {
  if (sorted.length === 0) return null;
  return sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]!;
}

function summarise(samples: number[]): { n: number; p50Ms: number | null; p95Ms: number | null; maxMs: number | null } {
  const s = [...samples].sort((a, b) => a - b);
  return { n: s.length, p50Ms: pct(s, 0.5), p95Ms: pct(s, 0.95), maxMs: s.length ? s[s.length - 1]! : null };
}

export class IndexLag {
  private samples: Record<LagSource, number[]> = { webhook: [], stream: [], poll: [] };
  private lastAt: Record<LagSource, number | null> = { webhook: null, stream: null, poll: null };
  private lastSlot: number | null = null;
  private lastAnyAt: number | null = null;

  constructor(private readonly now: () => number = Date.now) {}

  record(r: LagRecord): void {
    const t = this.now();
    this.lastAnyAt = t;
    this.lastAt[r.source] = t;
    if (typeof r.slot === "number" && Number.isFinite(r.slot) && r.slot >= 0 && (this.lastSlot === null || r.slot > this.lastSlot)) {
      this.lastSlot = r.slot;
    }
    if (typeof r.blockTimeSec === "number" && Number.isFinite(r.blockTimeSec) && r.blockTimeSec > 0) {
      // Block times are whole seconds: the delay has a +-1 s floor. A clock that runs ahead of the chain's gives a negative delay: clamp to 0.
      const delay = Math.max(0, t - r.blockTimeSec * 1000);
      const ring = this.samples[r.source];
      ring.push(delay);
      if (ring.length > RING) ring.shift();
    }
  }

  snapshot(chainSlot: number | null): LagSnapshot {
    const t = this.now();
    const all = SOURCES.flatMap((s) => this.samples[s]);
    const bySource = Object.fromEntries(
      SOURCES.map((s) => [s, { ...summarise(this.samples[s]), lastIndexedAgeMs: this.lastAt[s] === null ? null : t - this.lastAt[s]! }]),
    ) as Record<LagSource, SourceLag>;
    return {
      lastIndexedSlot: this.lastSlot,
      lastIndexedAgeMs: this.lastAnyAt === null ? null : t - this.lastAnyAt,
      chainSlot,
      slotsBehind: chainSlot !== null && this.lastSlot !== null ? Math.max(0, chainSlot - this.lastSlot) : null,
      ingestDelay: summarise(all),
      bySource,
    };
  }
}

/** Single-flight, TTL-cached chain slot. A failed probe is cached for the same window as `null` (no retry storm) and reported as null. */
export function createChainSlotCache(opts: { getSlot: () => Promise<number>; ttlMs?: number; now?: () => number }): () => Promise<number | null> {
  const ttl = opts.ttlMs ?? 5_000;
  const now = opts.now ?? Date.now;
  let cached: { at: number; slot: number | null } | null = null;
  let inFlight: Promise<number | null> | null = null;
  return () => {
    if (cached && now() - cached.at < ttl) return Promise.resolve(cached.slot);
    if (inFlight) return inFlight;
    inFlight = (async () => {
      let slot: number | null = null;
      try {
        slot = await opts.getSlot();
      } catch {
        slot = null;
      }
      cached = { at: now(), slot };
      return slot;
    })().finally(() => {
      inFlight = null;
    });
    return inFlight;
  };
}

/** Process-wide instance the ingest paths report into. */
export const indexLag = new IndexLag();
