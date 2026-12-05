/**
 * VERSION-keyed account geometry for the indexer.
 *
 * The wrapper's account layout changes with its VERSION (u16 at account offset 8): v2.1 is VERSION 18
 * (group header 758 B, slot 2,325 B, portfolio 9,563 B, leg 152 B) and v2.2 is VERSION 19. The default
 * row is engine 514e416d variant D (header 790, slot 2,725, cap-1 market 4,107, portfolio 10,607 / disc 20,
 * leg 217). Live pre-migrate markets are still variant B (806 / 2,661 / 4,059). Reading one with the other's
 * offsets does not fail, it returns plausible garbage. So no
 * offset in the indexer is a literal any more: every market read goes through {@link readMarketGroupFields}
 * and every portfolio read through `layout/portfolio.ts`, both of which take their numbers from the SDK's
 * `LAYOUTS_BY_VERSION` table for the account's VERSION.
 *
 * An account whose VERSION the SDK does not know raises the SDK's `UnknownLayoutError`. Callers handle it
 * PER ACCOUNT with {@link reportUnknownLayout}: loud (error log, counter, Sentry once) and skipped for that
 * market only. It must never propagate out of a collect/discovery loop and wedge the other markets.
 */
import {
  ACCOUNT_KIND,
  UnknownLayoutError,
  WRAPPER_ACCOUNT_MAGIC,
  parseAssetOracleProfileV17,
  parseWrapperConfigV17,
  readWrapperHeader,
  resolveLayout,
  resolveMarketGeometry,
  LAYOUTS_BY_VERSION,
  LAYOUT_V22_VARIANT_B,
  LAYOUT_V22_VARIANT_C,
  SAME_VERSION_MARKET_ROWS,
  MARKET_MODE_V18,
  V17_ASSET_ORACLE_PROFILE_LEN,
  V17_HEADER_LEN,
  V17_WRAPPER_CONFIG_LEN,
  type LayoutTable,
  type MarketGeometry,
} from "@percolatorct/sdk";
import { createLogger, captureException } from "@percolatorct/shared";

const logger = createLogger("indexer:layout");

/** True when the buffer carries the wrapper account magic (any VERSION). Legacy (v1) accounts return false. */
export function hasWrapperMagic(data: Uint8Array): boolean {
  if (data.length < 11) return false;
  return readWrapperHeader(data, "hasWrapperMagic").magic === WRAPPER_ACCOUNT_MAGIC;
}

/** True when the buffer is a wrapper-magic account of the given kind byte (any VERSION). */
export function isWrapperKind(data: Uint8Array, kind: number): boolean {
  return hasWrapperMagic(data) && data[10] === kind;
}

function u128(data: Uint8Array, off: number): bigint {
  const dv = new DataView(data.buffer, data.byteOffset + off, 16);
  return dv.getBigUint64(0, true) | (dv.getBigUint64(8, true) << 64n);
}

/** What the indexer reads from a market account's group header and slot 0. */
export interface MarketGroupFields {
  layout: LayoutTable;
  geometry: MarketGeometry;
  vault: bigint;
  insurance: bigint;
  cTot: bigint;
  materializedPortfolioCount: bigint;
  /** Absolute offset of asset slot 0 (where its AssetOracleProfile starts), or null when no whole slot is present. */
  asset0ProfileOff: number | null;
}

/**
 * Read the group header of a market account using the geometry of its VERSION.
 *
 * VERSION picks the default row; `resolveMarketGeometry` then length-tiles same-VERSION alts (4059→B,
 * 4043→C, 4107→D) when the default row does not fit. `strictLength: false` still reads a header-only
 * prefix, so callers that slice must pass the original account `space` (pad to `space`) or live 4059
 * prefixes would be decoded with the D header (vault at +317 instead of +333).
 *
 * @throws UnknownLayoutError `TOO_SHORT`, `BAD_MAGIC`, `UNKNOWN_VERSION` or `WRONG_KIND`.
 */
export function readMarketGroupFields(data: Uint8Array, parser: string): MarketGroupFields {
  const geometry = resolveMarketGeometry(data, { parser, strictLength: false });
  const L = geometry.layout;
  const g = geometry.groupOff;
  return {
    layout: L,
    geometry,
    vault: u128(data, g + L.group.vault),
    insurance: u128(data, g + L.group.insurance),
    cTot: u128(data, g + L.group.cTot),
    materializedPortfolioCount: u128(data, g + L.group.materializedPortfolioCount),
    asset0ProfileOff: asset0ProfileOffset(data, geometry),
  };
}

/**
 * True when the market group's engine `mode` byte (group header, VERSION-keyed offset) is Resolved
 * (`MARKET_MODE_V18.Resolved`). The byte sits inside the group header, so the light registration slice holds it.
 *
 * @throws UnknownLayoutError like {@link readMarketGroupFields}.
 */
export function isMarketResolved(data: Uint8Array, parser: string): boolean {
  const geometry = resolveMarketGeometry(data, { parser, strictLength: false });
  return data[geometry.groupOff + geometry.layout.group.mode] === MARKET_MODE_V18.Resolved;
}

/**
 * Where asset 0's oracle profile starts, or null when the buffer does not hold all of it. Deliberately NOT
 * "slot 0 is whole": the light registration pass fetches a dataSlice that ends right after the asset-0 oracle
 * profile (no whole slot), and registration still needs the oracle authority out of it. Counting whole slots
 * returned null for every sliced market (oracle authority silently zero).
 */
function asset0ProfileOffset(data: Uint8Array, geometry: MarketGeometry): number | null {
  const off = geometry.slotsBase + geometry.layout.wrapperSlot.oracleProfile;
  return data.length >= off + V17_ASSET_ORACLE_PROFILE_LEN ? off : null;
}

/**
 * Bytes of a market account that registration parses, for ONE layout: everything up to the end of the asset-0
 * oracle profile (account header + wrapper config, market-group header, the profile). Derived from the table, no literal.
 */
export function registrationSliceLenFor(layout: LayoutTable): number {
  return layout.marketGroupOff + layout.marketGroupLen + layout.wrapperSlot.oracleProfile + V17_ASSET_ORACLE_PROFILE_LEN;
}

/**
 * The dataSlice length of the light discovery pass: the LARGEST registration prefix over every VERSION the SDK
 * knows (v2.2's group header is 48 B longer than v2.1's, so a slice sized for v2.1 cuts the v2.2 profile off).
 * A smaller slice for a smaller VERSION would still parse; a larger one is simply unused tail.
 */
export function registrationSliceLen(): number {
  let max = 0;
  for (const layout of LAYOUTS_BY_VERSION.values()) max = Math.max(max, registrationSliceLenFor(layout));
  // VERSION 19 has three market headers (B 806, C/D 790). LAYOUTS_BY_VERSION holds only the default
  // (D). The light GPA dataSlice must still cover a live pre-migrate 4059 B / 806-byte-header prefix
  // (592 + 806 + 512 = 1,910). Prefer the SDK alt-row map; fall back to the named B/C exports.
  const alts = SAME_VERSION_MARKET_ROWS ?? new Map([[19, [LAYOUT_V22_VARIANT_B, LAYOUT_V22_VARIANT_C]]]);
  for (const rows of alts.values()) {
    for (const layout of rows) max = Math.max(max, registrationSliceLenFor(layout));
  }
  return max;
}

/** True when `len` is a whole number of slots under the default row or a same-VERSION alt (B/C/D). */
export function marketRowFits(layout: LayoutTable, len: number): boolean {
  const body = len - layout.marketGroupOff - layout.marketGroupLen;
  return body >= layout.assetSlotStride && body % layout.assetSlotStride === 0;
}

/** Fail-closed gate for sliced VERSION-keyed discovery: skip when the allocated length tiles no known row. */
export function knownVersionedMarketLength(version: number, len: number): boolean {
  const def = LAYOUTS_BY_VERSION.get(version);
  if (def && marketRowFits(def, len)) return true;
  const alts = SAME_VERSION_MARKET_ROWS ?? new Map([[19, [LAYOUT_V22_VARIANT_B, LAYOUT_V22_VARIANT_C]]]);
  return (alts.get(version) ?? []).some((row) => marketRowFits(row, len));
}

/**
 * `mark_ewma_e6` of a wrapper market account (the fill-price proxy), VERSION-guarded: the wrapper config block
 * is the same 576 B in v2.1 and v2.2, but it is only read once the VERSION is known. Returns the raw e6 value.
 *
 * @throws UnknownLayoutError for an unknown VERSION / wrong kind / buffer shorter than header + config.
 */
export function readMarkEwmaE6(data: Uint8Array, parser: string): bigint {
  const layout = resolveLayout(data, { parser, kind: ACCOUNT_KIND.Market });
  // resolveLayout only needs the 16 B header; the config block is another 576 B. Typed, so a truncated buffer is loud per market.
  const need = V17_HEADER_LEN + V17_WRAPPER_CONFIG_LEN;
  if (data.length < need) {
    throw new UnknownLayoutError("TOO_SHORT", parser, `market too short for the wrapper config: ${data.length} < ${need}`, { version: layout.version, kind: ACCOUNT_KIND.Market });
  }
  return parseWrapperConfigV17(data, V17_HEADER_LEN).markEwmaE6;
}

/**
 * Asset `assetIndex`'s own oracle-profile `mark_ewma_e6` (raw e6), the per-asset fill-price proxy. The wrapper
 * config `mark_ewma_e6` ({@link readMarkEwmaE6}, account offset 248) is per market and holds asset 0's value, so
 * reading it for asset N > 0 prices that asset with asset 0's mark. Returns null when the index is not a whole slot
 * of the buffer.
 *
 * @throws UnknownLayoutError for an unknown VERSION / wrong kind / buffer shorter than the group header.
 */
export function readAssetMarkEwmaE6(data: Uint8Array, assetIndex: number, parser: string): bigint | null {
  const g = resolveMarketGeometry(data, { parser, strictLength: false });
  if (!Number.isInteger(assetIndex) || assetIndex < 0 || assetIndex >= g.slotCount) return null;
  return parseAssetOracleProfileV17(data, g.slotOff(assetIndex) + g.layout.wrapperSlot.oracleProfile).markEwmaE6;
}

let unknownLayoutTotal = 0;
const reported = new Set<string>();

/** Counter metric `indexer_unknown_layout_total` (process lifetime). Alert on any increase. */
export function getUnknownLayoutCount(): number {
  return unknownLayoutTotal;
}
/** Test hook. */
export function resetUnknownLayoutState(): void {
  unknownLayoutTotal = 0;
  reported.clear();
}

/**
 * Report an account that was skipped because its layout is not known. Never throws.
 * Logged at error level EVERY time the code/VERSION combination is first seen for the account (then once per
 * process, so a 60 s collect loop does not spam), counted, and sent to Sentry once.
 *
 * @returns true when `err` was an UnknownLayoutError (handled), false for any other error (caller decides).
 */
export function reportUnknownLayout(account: string, err: unknown, parser: string): boolean {
  if (!(err instanceof UnknownLayoutError)) return false;
  unknownLayoutTotal++;
  const key = `${account}:${err.code}:${err.version ?? "?"}`;
  if (reported.has(key)) return true;
  reported.add(key);
  logger.error("SKIPPED account with an unknown layout: this market is NOT indexed until the SDK knows its VERSION", {
    metric: "indexer_unknown_layout_total",
    account,
    parser,
    code: err.code,
    version: err.version,
    error: err.message.slice(0, 200),
  });
  try {
    captureException(err, { tags: { context: "indexer-unknown-layout" }, extra: { account, parser, code: err.code, version: err.version } });
  } catch {
    /* alerting must not break ingestion */
  }
  return true;
}

export { ACCOUNT_KIND };
