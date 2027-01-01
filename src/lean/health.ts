/**
 * /health and /ready of the self-hosted Lean indexer (pure, so the rules are tested without a server).
 *
 *  /health = "is the process doing its job": 200 while a pass finished in the last 5 min OR the catch-up is still making progress
 *            (new signatures, slots or rows in the last 5 min). It used to turn 503 for the whole first pass of a fresh or restored database
 *            (39 min on 22 Dec), which looked like an outage to the tunnel probe and to the monitor. status says "catching-up" then.
 *            status is ok only with a young clean pass over every listing, no catch-up, and nothing waited for through more than two whole passes (Indexer.upToDate); else catching-up.
 *  /ready  = "is the data complete enough to show": 200 only when status is ok, the last pass is under 2 min old and the live feed is not down.
 *            An app that wants fresh numbers waits for /ready; a probe that wants to know whether to restart the process uses /health.
 */
export const STALE_MS = 300_000;
export const READY_PASS_MS = 120_000;

export interface HealthIn {
  now: number;
  startedAt: number;
  lastPass: number; // 0 = no pass finished yet
  progressAt: number; // last time the catch-up moved (see Progress)
  passes: number;
  behind: boolean;
  backfilled: string | null;
  skipped: number;
  websocket?: "up" | "down" | "off";
  /** a transaction cannot be fetched: the rows after it wait, whatever the age of the last pass says */
  failing?: boolean;
  /** no recent clean pass over every source, or something has been waited for too long (Indexer.upToDate) */
  waiting?: boolean;
  staleMs?: number; // default 5 min (tests and drills shorten it)
}

export type Status = "ok" | "catching-up" | "degraded" | "stale";

export function healthOf(i: HealthIn): { ok: boolean; status: Status; lastPassAgeSec: number | null; lastProgressAgeSec: number } {
  const stale = i.staleMs ?? STALE_MS, passAge = i.lastPass ? i.now - i.lastPass : null;
  const progAge = i.now - Math.max(i.progressAt, i.startedAt); // a fresh process gets one stale window to show its first sign of life
  const ok = (passAge !== null && passAge < stale) || progAge < stale;
  const status: Status = !ok ? "stale" : i.skipped > 0 ? "degraded" : i.behind || i.waiting || i.backfilled === null ? "catching-up" : "ok";
  return { ok, status, lastPassAgeSec: passAge === null ? null : Math.round(passAge / 1000), lastProgressAgeSec: Math.round(progAge / 1000) };
}

export function readyOf(i: HealthIn): { ready: boolean; reasons: string[] } {
  const h = healthOf(i), reasons: string[] = [];
  if (!h.ok) reasons.push("no pass and no progress for 5 min (stale)");
  if (h.status === "catching-up") reasons.push(i.backfilled === null ? "first backfill not finished" : i.behind ? "catching up with the chain" : "no recent clean pass over every listing, or something has been waited for through more than two of them");
  if (h.status === "degraded") reasons.push("a transaction or a listing was given up on in the last 24 h (history has a gap)");
  if (i.lastPass && i.now - i.lastPass >= READY_PASS_MS) reasons.push(`last pass ${Math.round((i.now - i.lastPass) / 1000)}s ago (limit ${READY_PASS_MS / 1000}s)`);
  if (!i.lastPass) reasons.push("no pass finished yet");
  if (i.failing) reasons.push("a transaction cannot be fetched: newer rows wait behind it");
  if (i.websocket === "down") reasons.push("live feed (websocket) is down");
  return { ready: reasons.length === 0, reasons };
}

/** moves `at` whenever the snapshot (pass count, newest slot, row counts) changes: a catch-up that decodes transactions is alive even before its first pass ends */
export class Progress {
  at: number;
  private sig = "";
  constructor(now: number) { this.at = now; }
  observe(snapshot: unknown[], now: number): void {
    const s = JSON.stringify(snapshot);
    if (s !== this.sig) { this.sig = s; this.at = now; }
  }
}
