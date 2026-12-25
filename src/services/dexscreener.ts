import { createLogger } from "@percolatorct/shared";
import { sanitizeText, sanitizeLogoUrl, MAX_SYMBOL_LEN, MAX_NAME_LEN } from "./tokenMetadata.js";

const logger = createLogger("indexer:dexscreener");

/**
 * Market identity resolved from a mainnet contract address via DexScreener.
 *
 * Why DexScreener rather than DAS: a playground market tracks a MAINNET token
 * while the indexer talks to a devnet RPC, so DAS cannot see the asset at all.
 * DexScreener is chain-wide and keyed by contract address, and it carries a
 * curated image that on-chain metadata often lacks.
 */
export interface DexScreenerIdentity {
  symbol: string | null;
  name: string | null;
  logoUrl: string | null;
}

/** DexScreener accepts up to 30 comma-separated addresses per request. */
export const DEXSCREENER_MAX_BATCH = 30;

const API_BASE = "https://api.dexscreener.com/latest/dex/tokens";

/** Solana base58 — validated before interpolating into the request path. */
const BASE58_ADDRESS = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;

interface DexPair {
  chainId?: string;
  baseToken?: { address?: string; name?: string; symbol?: string };
  info?: { imageUrl?: string };
  liquidity?: { usd?: number };
}

function safeLiquidity(p: DexPair): number {
  const v: unknown = p.liquidity?.usd;
  return typeof v === "number" && Number.isFinite(v) && v > 0 ? v : 0;
}

/**
 * Pick the pair that best identifies `ca` and read the identity off it.
 *
 * Two things matter here:
 *
 *  - The queried token can appear as either side of a pair. Only a pair where it
 *    is the BASE token describes it; taking the first pair blindly would name a
 *    token after whatever it happens to be quoted against.
 *  - A token typically has many pairs of wildly varying quality. The deepest one
 *    is the most likely to carry a real image and a non-spoofed name, so pairs
 *    are ranked by USD liquidity rather than taking whatever the API listed first.
 */
function identityFromPairs(ca: string, pairs: DexPair[]): DexScreenerIdentity | null {
  const asBase = pairs.filter(
    (p) => p?.baseToken?.address === ca && (p.chainId === undefined || p.chainId === "solana"),
  );
  if (asBase.length === 0) return null;

  // Non-number or non-finite liquidity (NaN, Infinity, string, object) counts as 0:
  // a NaN comparator result makes the sort order engine-defined, letting a
  // shallow spoofed pair win. Array.prototype.sort is stable, so ties keep API order.
  asBase.sort((a, b) => safeLiquidity(b) - safeLiquidity(a));

  // The deepest pair may still lack an image while a shallower one has it, so
  // fall back through the ranked list for the logo specifically.
  const best = asBase[0];
  const logoUrl =
    sanitizeLogoUrl(best.info?.imageUrl) ??
    asBase.map((p) => sanitizeLogoUrl(p.info?.imageUrl)).find((u) => u != null) ??
    null;

  return {
    symbol: sanitizeText(best.baseToken?.symbol, MAX_SYMBOL_LEN),
    name: sanitizeText(best.baseToken?.name, MAX_NAME_LEN),
    logoUrl,
  };
}

/**
 * The /latest/dex/tokens endpoint returns at most this many pairs in total, however
 * many addresses were asked for. One busy token (SOL, USDC, ...) can fill the whole
 * reply on its own, so a reply of this size may be missing other requested tokens.
 */
export const DEXSCREENER_PAIR_CAP = 30;

/**
 * Upper bound on follow-up requests one resolveIdentitiesByCa call may make to
 * re-ask addresses starved out of a capped reply. A call therefore makes at most
 * 1 + DEXSCREENER_MAX_EXTRA_REQUESTS requests.
 */
export const DEXSCREENER_MAX_EXTRA_REQUESTS = 8;

/** One request; the pair list, or null when the request failed (already logged). */
async function fetchPairs(cas: string[], timeoutMs: number): Promise<DexPair[] | null> {
  try {
    const res = await fetch(`${API_BASE}/${cas.join(",")}`, {
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (!res.ok) {
      logger.warn("DexScreener request failed", { status: res.status, count: cas.length });
      return null;
    }
    const json = (await res.json()) as { pairs?: DexPair[] } | null;
    return Array.isArray(json?.pairs) ? json.pairs : [];
  } catch (err) {
    logger.warn("DexScreener resolution error", {
      count: cas.length,
      error: err instanceof Error ? err.message : String(err),
    });
    return null;
  }
}

/**
 * Resolve identities for up to DEXSCREENER_MAX_BATCH contract addresses, returned
 * as a map keyed by the address that resolved.
 *
 * Normally ONE request. When the reply is at DEXSCREENER_PAIR_CAP, addresses it
 * did not resolve may simply have been crowded out by busier tokens, so they are
 * asked again in smaller groups (halving a group that resolved nothing), with at
 * most DEXSCREENER_MAX_EXTRA_REQUESTS follow-ups. A reply under the cap is
 * complete: an address missing from it is unknown and is not re-asked.
 *
 * Addresses that DexScreener doesn't know (or that only appear as a quote token)
 * are simply absent from the map — callers treat that as "learned nothing" and
 * keep whatever they already had. Never throws on a resolution failure: it must
 * not take down the cycle that called it.
 */
export async function resolveIdentitiesByCa(
  contractAddresses: string[],
  timeoutMs = 10_000,
): Promise<Map<string, DexScreenerIdentity>> {
  const out = new Map<string, DexScreenerIdentity>();

  const valid = contractAddresses.filter((ca) => BASE58_ADDRESS.test(ca));
  if (valid.length === 0) return out;
  if (valid.length > DEXSCREENER_MAX_BATCH) {
    // Caller error rather than silent truncation — chunk before calling.
    throw new Error(
      `resolveIdentitiesByCa: ${valid.length} addresses exceeds the ${DEXSCREENER_MAX_BATCH} per-request limit`,
    );
  }

  // Groups still to ask. The first is the whole request; later ones are the
  // addresses a capped reply left unresolved.
  const queue: string[][] = [valid];
  let extra = 0;
  while (queue.length > 0) {
    const group = queue.shift()!;
    if (group !== valid) {
      if (extra >= DEXSCREENER_MAX_EXTRA_REQUESTS) break;
      extra++;
    }

    const pairs = await fetchPairs(group, timeoutMs);
    // A failed request stops the pass: re-asking a struggling API only adds load.
    if (pairs === null) break;

    // One flat pair list covers every requested address, so group by base token.
    const unresolved: string[] = [];
    for (const ca of group) {
      if (out.has(ca)) continue;
      const identity = identityFromPairs(ca, pairs);
      if (identity && (identity.symbol || identity.name || identity.logoUrl)) {
        out.set(ca, identity);
      } else {
        unresolved.push(ca);
      }
    }

    if (pairs.length < DEXSCREENER_PAIR_CAP || unresolved.length === 0) continue;
    if (unresolved.length < group.length) {
      // Others in the group took the space; the rest may fit on their own.
      queue.push(unresolved);
    } else if (unresolved.length > 1) {
      // Nothing resolved, so the same set again would get the same reply: halve it.
      const mid = Math.ceil(unresolved.length / 2);
      queue.push(unresolved.slice(0, mid), unresolved.slice(mid));
    }
    // A single address whose own reply is capped without it can't be helped by re-asking.
  }

  if (extra > 0) {
    logger.info("DexScreener re-asked addresses missing from a capped reply", {
      count: valid.length,
      extraRequests: extra,
      resolved: out.size,
    });
  }

  return out;
}

/** Split a list into DEXSCREENER_MAX_BATCH-sized chunks for resolveIdentitiesByCa. */
export function chunkForDexScreener<T>(items: T[], size = DEXSCREENER_MAX_BATCH): T[][] {
  const chunks: T[][] = [];
  for (let i = 0; i < items.length; i += size) chunks.push(items.slice(i, i + size));
  return chunks;
}
