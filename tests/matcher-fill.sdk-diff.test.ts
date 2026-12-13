/**
 * Differential: the indexer's matcher-fill decoder (src/parsers/matcherFill.ts) vs the vendored SDK's
 * matcher ABI (vendor/percolatorct-sdk-9.0.0-candidate.tgz: `decodeMatcherReturn` from abi/instructions,
 * `encodeMatcherBatchCall` / `decodeMatcherCallExt` / `decodeMatcherRequestedFeeBps` from abi/matcher-v2).
 *
 * The SDK has no tag-0 / tag-3 call DECODER and no v2/v3 call-extension decoder, so the SDK side of a
 * call is: the SDK's length constants, its v1 ext decoder plus byte-exact re-encode of v2/v3 blocks
 * through `encodeMatcherCallExtV2/V3` (growth-v19), the percolator-match `MatcherCall::parse` offsets
 * for tag 0, and for tag 3 a byte-exact re-encode of the legs through `encodeMatcherBatchCall`.
 *
 * Inputs: (1) every matcher CPI and ctx return in tests/fixtures, (2) real public-devnet matcher CPIs
 * + matcher ctx accounts (tests/fixtures/matcher-fill-devnet-20261212.json, read-only fetch),
 * (3) 10,000 seeded mutations of those real bytes (cut 1..8 bytes, flipped byte 0, one u64 field
 * set to u64::MAX or one i128 field set to i128::MAX / i128::MIN / -1).
 *
 * Compared per decode: side, size, price (booked oracle price and matcher exec price), fee (matcher
 * fee bits: the indexer does not decode them), maker (lp_account_id; the taker is not in matcher
 * bytes), req_id, asset, and error-vs-null. Compared per trade row: resolveCpiLeg kind, size, price,
 * exact, against the same resolution done on the SDK decodes. MFSDK_REPORT=<path> writes the tallies as JSON.
 *
 * Found on real devnet (2026-12-13): 15 of 16 live matcher ctx returns carry requested_fee_bps (flags bits
 * 22..31, 21-25 bps) and match a successful trade's req_id. The SDK's decodeMatcherReturn gates on the v1
 * KNOWN_FLAGS and throws on all 15; the indexer decodes them correctly but never reads the fee.
 */
import { describe, it, expect, vi } from "vitest";
import { readFileSync, readdirSync, statSync, writeFileSync } from "node:fs";

// matcherFill.ts imports createLogger from @percolatorct/shared only for its summary log.
vi.mock("@percolatorct/shared", () => ({ createLogger: () => ({ info() {}, warn() {}, error() {}, debug() {} }) }));

import {
  decodeMatcherCall, decodeMatcherReturn, decodeBase58Fast, cpiEvidence, resolveCpiLeg,
  type ContextRead, type CpiLegResolution,
} from "../src/parsers/matcherFill.js";
import {
  decodeMatcherReturn as sdkDecodeReturn, encodeMatcherReturn as sdkEncodeReturn, encodeMatcherBatchCall,
  decodeMatcherCallExt, decodeMatcherRequestedFeeBps, MATCHER_CALL_LEN, MATCHER_CALL_EXT_OFFSET,
  MATCHER_CALL_EXT_LEN, MATCHER_BATCH_HEADER_LEN, MATCHER_BATCH_LEG_LEN, MATCHER_RETURN_LEN,
  encodeMatcherCallExtV2, encodeMatcherCallExtV3, MATCHER_CALL_EXT_V2_LEN, MATCHER_CALL_EXT_V3_LEN,
  MATCHER_CALL_EXT_VERSION_V2, MATCHER_CALL_EXT_VERSION_V3, MATCHER_RETURN_KNOWN_FLAGS_V2,
  MATCHER_RETURN_FLAG_REQUESTED_FEE_MASK,
} from "@percolatorct/sdk";

// ---------------------------------------------------------------- SDK-side decoders
const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
/** Plain bigint base58 (independent of decodeBase58Fast). */
function b58(s: string): Uint8Array {
  let n = 0n;
  for (const c of s) {
    const d = B58.indexOf(c);
    if (d < 0) throw new Error("bad base58");
    n = n * 58n + BigInt(d);
  }
  const out: number[] = [];
  while (n > 0n) { out.unshift(Number(n & 0xffn)); n >>= 8n; }
  for (const c of s) { if (c !== "1") break; out.unshift(0); }
  return Uint8Array.from(out);
}
const U64 = (1n << 64n) - 1n;
const I128_MAX = (1n << 127n) - 1n;
const I128_MIN = -(1n << 127n);
function u128le(b: Uint8Array, o: number): bigint {
  let x = 0n;
  for (let i = 15; i >= 0; i--) x = (x << 8n) | BigInt(b[o + i]);
  return x;
}
const i128le = (b: Uint8Array, o: number): bigint => { const u = u128le(b, o); return u >= 1n << 127n ? u - (1n << 128n) : u; };
const u64le = (b: Uint8Array, o: number): bigint => u128le(Uint8Array.from([...b.subarray(o, o + 8), ...new Array(8).fill(0)]), 0);
const u16le = (b: Uint8Array, o: number): number => b[o] | (b[o + 1] << 8);
const eqBytes = (a: Uint8Array, b: Uint8Array) => a.length === b.length && a.every((x, i) => x === b[i]);

interface Leg { assetIndex: number; oraclePriceE6: bigint; reqSize: bigint }
interface Call { batch: boolean; reqId: bigint; lpAccountId: bigint; legs: Leg[] }

/**
 * One call-extension block, by length: 24 (v0/v1, SDK `decodeMatcherCallExt`), 40 (v2) or 72 (v3).
 * The SDK has no v2/v3 decoder, only `encodeMatcherCallExtV2/V3`: the v1 part goes through the v1
 * decoder (version byte set to 1, as percolator-match `CallExt::parse_v2/v3` does) and the whole
 * block must re-encode byte-identically through the SDK encoder.
 */
function sdkDecodeExt(e: Uint8Array): void {
  if (e.length === MATCHER_CALL_EXT_LEN) { decodeMatcherCallExt(e); return; }
  const ver = e.length === MATCHER_CALL_EXT_V2_LEN ? MATCHER_CALL_EXT_VERSION_V2 : e.length === MATCHER_CALL_EXT_V3_LEN ? MATCHER_CALL_EXT_VERSION_V3 : -1;
  if (ver < 0 || e[0] !== ver) throw new Error(`ext len ${e.length} version ${e[0]}`);
  const v1 = e.slice(0, MATCHER_CALL_EXT_LEN);
  v1[0] = 1;
  const ext = decodeMatcherCallExt(v1)!;
  const lpPositionQ = i128le(e, 24);
  if (lpPositionQ === I128_MIN) throw new Error("lp_position_q i128::MIN");
  let re: Uint8Array;
  if (ver === MATCHER_CALL_EXT_VERSION_V2) re = encodeMatcherCallExtV2({ ...ext, lpPositionQ });
  else {
    const inventoryCapQ = u128le(e, 40);
    if (inventoryCapQ > I128_MAX) throw new Error("inventory_cap_q > i128::MAX");
    re = encodeMatcherCallExtV3({ ...ext, lpPositionQ }, { inventoryCapQ, liquidityNotionalE6: u128le(e, 56) });
  }
  if (!eqBytes(re, e)) throw new Error("SDK ext re-encode differs");
}

/**
 * Throws wherever the matcher program refuses the instruction: percolator-match (growth-v19 2b08537)
 * `MatcherCall::parse` + `parse_ext_caps` for tag 0 (len >= 67; ext v3 => exactly 115, v2 => exactly 83,
 * else bytes 43..67 are a v0/v1 block, trailing bytes ignored), `process_batch_call` for tag 3
 * (1..=16 legs, len = legs or legs + n x 24/40/72-byte ext).
 */
function sdkDecodeCall(b: Uint8Array): Call {
  if (b.length < 1) throw new Error("empty");
  if (b[0] === 0) {
    if (b.length < MATCHER_CALL_LEN) throw new Error(`tag-0 len ${b.length} < ${MATCHER_CALL_LEN}`);
    const ver = b[MATCHER_CALL_EXT_OFFSET];
    const extLen = ver === MATCHER_CALL_EXT_VERSION_V3 ? MATCHER_CALL_EXT_V3_LEN : ver === MATCHER_CALL_EXT_VERSION_V2 ? MATCHER_CALL_EXT_V2_LEN : MATCHER_CALL_EXT_LEN;
    if (extLen !== MATCHER_CALL_EXT_LEN && b.length !== MATCHER_CALL_EXT_OFFSET + extLen) throw new Error(`tag-0 ext v${ver} len ${b.length}`);
    sdkDecodeExt(b.subarray(MATCHER_CALL_EXT_OFFSET, MATCHER_CALL_EXT_OFFSET + extLen));
    return { batch: false, reqId: u64le(b, 1), lpAccountId: u64le(b, 11), legs: [{ assetIndex: u16le(b, 9), oraclePriceE6: u64le(b, 19), reqSize: i128le(b, 27) }] };
  }
  if (b[0] === 3) {
    const n = b.length > 1 ? b[1] : 0;
    if (n < 1 || n > 16) throw new Error(`batch n ${n}`);
    const legsEnd = MATCHER_BATCH_HEADER_LEN + n * MATCHER_BATCH_LEG_LEN;
    const extLen = [0, MATCHER_CALL_EXT_LEN, MATCHER_CALL_EXT_V2_LEN, MATCHER_CALL_EXT_V3_LEN].find((l) => b.length === legsEnd + n * l);
    if (extLen === undefined) throw new Error(`batch len ${b.length} (n ${n})`);
    const legs: Leg[] = [];
    for (let i = 0; i < n; i++) {
      const o = MATCHER_BATCH_HEADER_LEN + i * MATCHER_BATCH_LEG_LEN;
      legs.push({ assetIndex: u16le(b, o), oraclePriceE6: u64le(b, o + 2), reqSize: i128le(b, o + 10) });
    }
    const exts = extLen ? legs.map((_, i) => b.slice(legsEnd + i * extLen, legsEnd + (i + 1) * extLen)) : undefined;
    exts?.forEach(sdkDecodeExt);
    const call = { batch: true, reqId: u64le(b, 2), lpAccountId: u64le(b, 10), legs };
    // encodeMatcherBatchCall only takes 24-byte exts: round-trip the legs part (and the exts when they are v1)
    const re = encodeMatcherBatchCall(call.reqId, call.lpAccountId, legs, extLen === MATCHER_CALL_EXT_LEN ? exts : undefined);
    if (!eqBytes(re, b.subarray(0, re.length))) throw new Error("SDK re-encode differs");
    return call;
  }
  throw new Error(`matcher tag ${b[0]}`);
}

// ---------------------------------------------------------------- field-by-field tallies
type Tally = Record<string, { compared: number; mismatch: number }>;
const sign = (x: bigint) => (x > 0n ? 1 : x < 0n ? -1 : 0);
function bump(t: Tally, field: string, same: boolean) {
  const e = (t[field] ??= { compared: 0, mismatch: 0 });
  e.compared++;
  if (!same) e.mismatch++;
}
/** error-vs-null: the indexer returns null, the SDK side throws. */
function bumpOutcome(t: Tally, idxOk: boolean, sdkOk: boolean, lenient: string[], tag: string) {
  bump(t, "errorVsNull", idxOk === sdkOk);
  if (idxOk && !sdkOk) lenient.push(tag);
  if (!idxOk && sdkOk) bump(t, "errorVsNull:idxNullSdkOk", false);
}

function diffCall(t: Tally, bytes: Uint8Array, lenient: string[], tag: string): { idx: Call | null; sdk: Call | null } {
  const idx = decodeMatcherCall(bytes);
  let sdk: Call | null = null;
  try { sdk = sdkDecodeCall(bytes); } catch { sdk = null; }
  bumpOutcome(t, idx !== null, sdk !== null, lenient, tag);
  if (idx && sdk) {
    bump(t, "call.batch", idx.batch === sdk.batch);
    bump(t, "call.reqId", idx.reqId === sdk.reqId);
    bump(t, "call.maker(lpAccountId)", idx.lpAccountId === sdk.lpAccountId);
    bump(t, "call.legCount", idx.legs.length === sdk.legs.length);
    sdk.legs.forEach((l, i) => {
      const m = idx.legs[i];
      bump(t, "call.asset", m?.assetIndex === l.assetIndex);
      bump(t, "call.price(oracle)", m?.oraclePriceE6 === l.oraclePriceE6);
      bump(t, "call.size(reqSize)", m?.reqSize === l.reqSize);
      bump(t, "call.side", m !== undefined && sign(m.reqSize) === sign(l.reqSize));
    });
  }
  return { idx, sdk };
}

type SdkRet = ReturnType<typeof sdkDecodeReturn> & { requestedFeeBps: number };
/**
 * SDK `decodeMatcherReturn` gates `flags` on the v1 `MATCHER_RETURN_KNOWN_FLAGS` and throws on bits 22..31
 * (requested_fee_bps). The live devnet v2.2 matchers set those bits on every non-zero fill and the deployed
 * wrapper accepts them (the req_ids match successful trades), so the SDK side used for fields and rows is:
 * strict decode, else, when every set bit is inside `MATCHER_RETURN_KNOWN_FLAGS_V2`, the same SDK decoder
 * on a copy with the fee bits cleared, plus `decodeMatcherRequestedFeeBps` on the real flags.
 */
function sdkDecodeReturnV2(bytes: Uint8Array): SdkRet {
  try {
    const r = sdkDecodeReturn(bytes);
    return { ...r, requestedFeeBps: decodeMatcherRequestedFeeBps(r.flags) };
  } catch (e) {
    if (bytes.length < MATCHER_RETURN_LEN) throw e;
    const flags = new DataView(bytes.buffer, bytes.byteOffset, 8).getUint32(4, true);
    if ((flags & ~MATCHER_RETURN_KNOWN_FLAGS_V2) !== 0) throw e;
    const masked = bytes.slice(0, MATCHER_RETURN_LEN);
    new DataView(masked.buffer).setUint32(4, (flags & ~MATCHER_RETURN_FLAG_REQUESTED_FEE_MASK) >>> 0, true);
    return { ...sdkDecodeReturn(masked), flags, requestedFeeBps: decodeMatcherRequestedFeeBps(flags) };
  }
}

function diffReturn(t: Tally, bytes: Uint8Array, lenient: string[], tag: string) {
  const idx = decodeMatcherReturn(bytes);
  let strictOk = true;
  try { sdkDecodeReturn(bytes); } catch { strictOk = false; }
  let sdk: SdkRet | null = null;
  try { sdk = sdkDecodeReturnV2(bytes); } catch { sdk = null; }
  // the strict SDK decoder refusing a return the v2-aware gate accepts (fee bits set)
  bump(t, "sdkStrictV1Gate.rejectsV2Return", !(sdk !== null && !strictOk));
  bumpOutcome(t, idx !== null, sdk !== null, lenient, tag);
  if (idx && sdk) {
    bump(t, "ret.abiVersion", idx.abiVersion === sdk.abiVersion);
    bump(t, "ret.flags", idx.flags === sdk.flags);
    bump(t, "ret.price(exec)", idx.execPriceE6 === sdk.execPriceE6);
    bump(t, "ret.price(oracle)", idx.oraclePriceE6 === sdk.oraclePriceE6);
    bump(t, "ret.size(execSize)", idx.execSize === sdk.execSize);
    bump(t, "ret.side", sign(idx.execSize) === sign(sdk.execSize));
    bump(t, "ret.reqId", idx.reqId === sdk.reqId);
    bump(t, "ret.maker(lpAccountId)", idx.lpAccountId === sdk.lpAccountId);
    bump(t, "ret.asset", idx.assetIndex === sdk.assetIndex);
    // fee: the indexer keeps the raw flags but never reads the matcher's fee bits (a TradeCpi row's fee is the wire fee_bps cap, #388).
    bump(t, "ret.fee(requestedFeeBps; idx not decoded)", sdk.requestedFeeBps === 0);
    bump(t, "ret.fee(backingFeeCapBps; idx not decoded)", sdk.backingFeeCapBps === 0);
  }
  return sdk;
}

// ---------------------------------------------------------------- trade-row resolution
type Row = { kind: string; size?: bigint; price?: bigint; exact?: boolean };
const rowOf = (r: CpiLegResolution): Row =>
  r.kind === "fill" ? { kind: "fill", size: r.sizeValue, price: r.priceE6, exact: r.exact } : r.kind === "skip" ? { kind: `skip:${r.reason}` } : { kind: r.kind };

interface Case {
  callB58: string;
  /** the same call already decoded from base58 (saves the bigint decode on the SDK side) */
  callBytes?: Uint8Array;
  isBatch: boolean;
  /** single route: the matcher ctx account bytes the reader returns (null = account has no data) */
  ctx: Uint8Array | null;
  /** batch route: tx return data */
  returnData?: { programId: string; data: Uint8Array };
  /** the wrapper instruction's own leg (not mutated): asset, side, wire size */
  wire: { assetIndex: number; side: "long" | "short"; sizeAbs: bigint }[];
}
const MATCHER = "AsHvEJ8zNctKmdeS57H5E4w6nkTLi3bPVpd6ZCLc2ayN";
const CTX = "MatcherCtx111111111111111111111111111111111";
const OUTER = ["a", "b", "c", "d", MATCHER, CTX];

async function idxRows(c: Case): Promise<Row[]> {
  const ev = cpiEvidence(OUTER, [{ programId: MATCHER, data: c.callB58 }], c.returnData ?? null, c.isBatch);
  const read = async (): Promise<ContextRead> => ({ kind: "ok", ret: c.ctx ? decodeMatcherReturn(c.ctx) : null });
  return Promise.all(c.wire.map(async (w, legPos) =>
    rowOf(await resolveCpiLeg({ evidence: ev, assetIndex: w.assetIndex, side: w.side, wireSizeAbs: w.sizeAbs, legPos, readContext: read, policy: "request" }))));
}

const abs = (x: bigint) => (x < 0n ? -x : x);
function sdkRows(c: Case): Row[] {
  let call: Call | null = null;
  try { call = sdkDecodeCall(c.callBytes ?? b58(c.callB58)); } catch { call = null; }
  return c.wire.map((w, legPos) => {
    if (!call || call.batch !== c.isBatch) return { kind: "legacy" };
    const leg = call.legs[legPos];
    const wireSigned = w.side === "long" ? w.sizeAbs : -w.sizeAbs;
    if (!leg || leg.assetIndex !== w.assetIndex || leg.oraclePriceE6 === 0n || leg.reqSize === 0n || sign(leg.reqSize) !== sign(wireSigned) || abs(leg.reqSize) > w.sizeAbs) return { kind: "legacy" };
    let retBytes: Uint8Array | null = null;
    if (c.isBatch) {
      const rd = c.returnData;
      if (rd && rd.programId === MATCHER && rd.data.length === call.legs.length * MATCHER_RETURN_LEN) retBytes = rd.data.subarray(legPos * MATCHER_RETURN_LEN, (legPos + 1) * MATCHER_RETURN_LEN);
    } else retBytes = c.ctx;
    let ret: SdkRet | null = null;
    if (retBytes) { try { ret = sdkDecodeReturnV2(retBytes); } catch { ret = null; } }
    const matched = ret && ret.valid && !ret.rejected && ret.reqId === call.reqId && ret.lpAccountId === call.lpAccountId &&
      ret.assetIndex === BigInt(leg.assetIndex) && ret.oraclePriceE6 === leg.oraclePriceE6 && abs(ret.execSize) <= abs(leg.reqSize) &&
      (ret.execSize === 0n || sign(ret.execSize) === sign(leg.reqSize));
    if (matched) return ret!.execSize === 0n ? { kind: "skip:zero-fill" } : { kind: "fill", size: abs(ret!.execSize), price: leg.oraclePriceE6, exact: true };
    return { kind: "fill", size: abs(leg.reqSize), price: leg.oraclePriceE6, exact: false };
  });
}

const sameRow = (x: Row, y: Row) => x.kind === y.kind && x.size === y.size && x.price === y.price && x.exact === y.exact;
/**
 * `unmutated`: the same case before the call bytes were mutated. A split where the SDK side refuses the
 * call (legacy) while the indexer writes exactly the row it writes for the unmutated call is counted
 * apart (`rowSplit.sdkRefuses.idxRowUnchanged`): the indexer's stored price/size did not move.
 */
async function diffRows(t: Tally, c: Case, mism: string[], tag: string, unmutated?: Case) {
  const a = await idxRows(c);
  const b = sdkRows(c);
  const split = a.some((r, i) => !sameRow(r, b[i]));
  const base = unmutated && split ? await idxRows(unmutated) : null;
  a.forEach((r, i) => {
    const s = b[i];
    const explained = !sameRow(r, s) && s.kind === "legacy" && base !== null && sameRow(r, base[i]);
    if (explained) { bump(t, "rowSplit.sdkRefuses.idxRowUnchanged", true); return; }
    bump(t, "row.kind", r.kind === s.kind);
    bump(t, "row.size", r.size === s.size);
    bump(t, "row.price", r.price === s.price);
    bump(t, "row.exact", r.exact === s.exact);
    if (!sameRow(r, s)) mism.push(`${tag} leg${i} idx=${JSON.stringify(r, big)} sdk=${JSON.stringify(s, big)}`);
  });
}
const big = (_: string, v: unknown) => (typeof v === "bigint" ? v.toString() : v);

/** The real call's own legs as the wrapper wire (no clip) and a MatcherReturn the wrapper would accept for it. */
function wireOf(call: Call) {
  return call.legs.map((l) => ({ assetIndex: l.assetIndex, side: (l.reqSize > 0n ? "long" : "short") as "long" | "short", sizeAbs: abs(l.reqSize) }));
}
function acceptedReturn(call: Call, leg: Leg, partial: boolean): Uint8Array {
  const exec = partial ? leg.reqSize / 2n : leg.reqSize;
  return sdkEncodeReturn({ abiVersion: 3, execPriceE6: leg.oraclePriceE6, execSize: exec, reqId: call.reqId, lpAccountId: call.lpAccountId, oraclePriceE6: leg.oraclePriceE6, assetIndex: BigInt(leg.assetIndex), valid: true, partialOk: partial, rejected: false, backingFeeCapBps: 0 });
}

// ---------------------------------------------------------------- corpora
/** Base58 encode (digit-array, no bigint). */
function enc58(b: Uint8Array): string {
  const digits: number[] = [];
  for (const x of b) {
    let carry = x;
    for (let j = 0; j < digits.length; j++) { carry += digits[j] << 8; digits[j] = carry % 58; carry = (carry / 58) | 0; }
    while (carry > 0) { digits.push(carry % 58); carry = (carry / 58) | 0; }
  }
  let s = "";
  for (const x of b) { if (x !== 0) break; s += "1"; }
  for (let j = digits.length - 1; j >= 0; j--) s += B58[digits[j]];
  return s;
}

interface RawCall { src: string; matcher: string; data: string; ctxHex?: string; returnData?: { programId: string; b64: string } }
/** Every matcher CPI (inner ix of a wrapper TradeCpi(10)/BatchTradeCpi(67) whose program is the ix's accounts[4]) in tests/fixtures. */
function fixtureCorpus(): { calls: RawCall[]; returns: { src: string; hex: string }[]; files: number } {
  const calls: RawCall[] = [];
  const returns: { src: string; hex: string }[] = [];
  const root = new URL("./fixtures/", import.meta.url).pathname;
  const files: string[] = [];
  const walkDir = (d: string) => readdirSync(d).forEach((f) => { const p = d + f; statSync(p).isDirectory() ? walkDir(p + "/") : f.endsWith(".json") && !f.startsWith("matcher-fill-devnet-") && files.push(p); });
  walkDir(root);
  const keyOf = (k: unknown) => (typeof k === "string" ? k : (k as { pubkey?: string })?.pubkey);
  const take = (src: string, outer: { programId?: string; accounts?: unknown[]; data?: string }, inner: { programId?: string; data?: string }[], keys: unknown[], rd?: { programId: string; data: [string, string] }, ctxHex?: string) => {
    const acc = (outer.accounts ?? []).map((a) => (typeof a === "number" ? keyOf(keys[a]) : keyOf(a)));
    if (acc.length < 6 || typeof outer.data !== "string") return;
    const tag = b58(outer.data)[0];
    if (tag !== 10 && tag !== 67) return;
    for (const ix of inner) if (ix.programId === acc[4] && typeof ix.data === "string") calls.push({ src, matcher: acc[4]!, data: ix.data, ctxHex, ...(rd ? { returnData: { programId: rd.programId, b64: rd.data[0] } } : {}) });
  };
  const visit = (src: string, node: any, ctxHex?: string): void => {
    if (!node || typeof node !== "object") return;
    if (typeof node.ctxReturnHex === "string") { returns.push({ src, hex: node.ctxReturnHex }); ctxHex = node.ctxReturnHex; }
    const msg = node.transaction?.message;
    if (msg?.instructions && node.meta) {
      const keys = msg.accountKeys ?? [];
      const groups = new Map<number, any[]>((node.meta.innerInstructions ?? []).map((g: any) => [g.index, g.instructions]));
      msg.instructions.forEach((ix: any, i: number) => {
        const inner = (groups.get(i) ?? []).map((x: any) => ({ programId: x.programId ?? keyOf(keys[x.programIdIndex]), data: x.data }));
        take(src, { ...ix, programId: ix.programId ?? keyOf(keys[ix.programIdIndex]) }, inner, keys, node.meta.returnData ?? undefined, ctxHex);
      });
      return;
    }
    if (Array.isArray(node.instructions) && node.instructions.some((ix: any) => ix && "innerInstructions" in ix)) {
      for (const ix of node.instructions) take(src, ix, ix.innerInstructions ?? [], [], undefined, ctxHex);
      return;
    }
    for (const v of Object.values(node)) visit(src, v, ctxHex);
  };
  for (const f of files) visit(f.slice(root.length), JSON.parse(readFileSync(f, "utf8")));
  return { calls, returns, files: files.length };
}

const devnet = JSON.parse(readFileSync(new URL("./fixtures/matcher-fill-devnet-20261212.json", import.meta.url), "utf8")) as {
  fetch: { matcher: string; sigs: number; ok: number; fetched: number }[];
  calls: { sig: string; slot: number; matcher: string; ctx: string; data: string; returnData?: { programId: string; b64: string } }[];
  ctxReturns: { ctx: string; hex64: string }[];
};

/** mulberry32 */
function rng(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
function putLE(b: Uint8Array, o: number, v: bigint, len: number) {
  let u = v < 0n ? (1n << BigInt(len * 8)) + v : v;
  for (let i = 0; i < len; i++) { b[o + i] = Number(u & 0xffn); u >>= 8n; }
}
/** u64 / i128 field offsets of a call (per leg for tag 3) and of a MatcherReturn. */
function maxFields(b: Uint8Array, isReturn: boolean): { name: string; off: number; len: 8 | 16 }[] {
  if (isReturn) return [{ name: "execPrice", off: 8, len: 8 }, { name: "execSize", off: 16, len: 16 }, { name: "reqId", off: 32, len: 8 }, { name: "lp", off: 40, len: 8 }, { name: "oracle", off: 48, len: 8 }, { name: "asset", off: 56, len: 8 }];
  if (b[0] === 0) return [{ name: "reqId", off: 1, len: 8 }, { name: "lp", off: 11, len: 8 }, { name: "oracle", off: 19, len: 8 }, { name: "reqSize", off: 27, len: 16 }];
  const f: { name: string; off: number; len: 8 | 16 }[] = [{ name: "reqId", off: 2, len: 8 }, { name: "lp", off: 10, len: 8 }];
  for (let i = 0; i < b[1]; i++) { const o = 18 + i * 26; f.push({ name: `leg${i}.oracle`, off: o + 2, len: 8 }, { name: `leg${i}.reqSize`, off: o + 10, len: 16 }); }
  return f;
}
function mutate(r: () => number, src: Uint8Array, isReturn: boolean): { bytes: Uint8Array; kind: string } {
  const pick = Math.floor(r() * 3);
  if (pick === 0) { const k = 1 + Math.floor(r() * 8); return { bytes: src.slice(0, Math.max(0, src.length - k)), kind: `cut${k}` }; }
  const b = src.slice();
  if (pick === 1) { b[0] ^= 1 + Math.floor(r() * 255); return { bytes: b, kind: "tagflip" }; }
  const fields = maxFields(b, isReturn).filter((f) => f.off + f.len <= b.length);
  const f = fields[Math.floor(r() * fields.length)];
  const v = f.len === 8 ? U64 : [I128_MAX, I128_MIN, -1n][Math.floor(r() * 3)];
  putLE(b, f.off, v, f.len);
  return { bytes: b, kind: `max:${f.name}` };
}

// ---------------------------------------------------------------- the run
const fx = fixtureCorpus();
const report: Record<string, unknown> = {};
const hex = (s: string) => Uint8Array.from(Buffer.from(s, "hex"));

describe("matcher fill decode: indexer vs vendored SDK", () => {
  it("(1) committed fixtures: every matcher CPI and ctx return decodes identically", async () => {
    const t: Tally = {};
    const lenient: string[] = [];
    const mism: string[] = [];
    for (const c of fx.calls) {
      const bytes = b58(c.data);
      bump(t, "bytes(base58)", eqBytes(decodeBase58Fast(c.data) ?? new Uint8Array(), bytes));
      const { sdk } = diffCall(t, bytes, lenient, `${c.src}`);
      if (!sdk) continue;
      const rd = c.returnData ? { programId: c.returnData.programId === c.matcher ? MATCHER : c.returnData.programId, data: Uint8Array.from(Buffer.from(c.returnData.b64, "base64")) } : undefined;
      await diffRows(t, { callB58: c.data, isBatch: sdk.batch, ctx: c.ctxHex ? hex(c.ctxHex) : null, returnData: rd, wire: wireOf(sdk) }, mism, c.src);
    }
    for (const r of fx.returns) diffReturn(t, hex(r.hex), lenient, r.src);
    report.fixtures = { files: fx.files, matcherCalls: fx.calls.length, ctxReturns: fx.returns.length, tally: t, lenient, rowMismatches: mism };
    expect(fx.calls.length).toBeGreaterThan(0);
    expect(fx.returns.length).toBeGreaterThan(0);
    expect(Object.entries(t).filter(([, v]) => v.mismatch > 0)).toEqual([]);
  });

  it("(2) real public-devnet matcher CPIs and ctx accounts: fields and rows identical; the strict SDK return decoder and the fee bits are the only splits", async () => {
    const t: Tally = {};
    const lenient: string[] = [];
    const mism: string[] = [];
    const ctxByAddr = new Map(devnet.ctxReturns.map((c) => [c.ctx, hex(c.hex64)]));
    for (const c of devnet.calls) {
      const bytes = b58(c.data);
      bump(t, "bytes(base58)", eqBytes(decodeBase58Fast(c.data) ?? new Uint8Array(), bytes));
      const { sdk } = diffCall(t, bytes, lenient, c.sig);
      if (!sdk) continue;
      const rd = c.returnData ? { programId: c.returnData.programId === c.matcher ? MATCHER : c.returnData.programId, data: Uint8Array.from(Buffer.from(c.returnData.b64, "base64")) } : undefined;
      if (rd) for (let i = 0; i + MATCHER_RETURN_LEN <= rd.data.length; i += MATCHER_RETURN_LEN) diffReturn(t, rd.data.subarray(i, i + MATCHER_RETURN_LEN), lenient, `${c.sig}:rd${i / 64}`);
      // the ctx as it is now (usually overwritten by a later trade), then a return the wrapper would accept for this call
      await diffRows(t, { callB58: c.data, isBatch: sdk.batch, ctx: ctxByAddr.get(c.ctx) ?? null, returnData: rd, wire: wireOf(sdk) }, mism, c.sig);
      if (!sdk.batch) for (const partial of [false, true]) await diffRows(t, { callB58: c.data, isBatch: false, ctx: acceptedReturn(sdk, sdk.legs[0], partial), wire: wireOf(sdk) }, mism, `${c.sig}:accepted${partial ? "Partial" : ""}`);
    }
    for (const c of devnet.ctxReturns) diffReturn(t, hex(c.hex64), lenient, c.ctx);
    const fills = devnet.calls.filter((c) => { const b = b58(c.data); return b[0] === 0 || b[0] === 3; });
    const feeBps: Record<number, number> = {};
    for (const c of devnet.ctxReturns) { const f = decodeMatcherRequestedFeeBps(new DataView(hex(c.hex64).buffer).getUint32(4, true)); feeBps[f] = (feeBps[f] ?? 0) + 1; }
    report.devnet = { fetch: devnet.fetch, matcherCalls: devnet.calls.length, fills: fills.length, uniqueTxs: new Set(devnet.calls.map((c) => c.sig)).size, ctxAccounts: devnet.ctxReturns.length, ctxRequestedFeeBps: feeBps, tally: t, lenient, rowMismatches: mism };
    expect(fills.length).toBeGreaterThan(500);
    // 15 of the 16 live ctx returns carry requested_fee_bps (bits 22..31) and match a successful trade's req_id:
    // the strict SDK decodeMatcherReturn (v1 KNOWN_FLAGS) throws on all 15; the indexer decodes them (correctly)
    // and never reads the fee. Nothing else differs: no price, size, side, maker, req_id or row split.
    expect(Object.fromEntries(Object.entries(t).filter(([, v]) => v.mismatch > 0).map(([k, v]) => [k, v.mismatch]))).toEqual({
      "sdkStrictV1Gate.rejectsV2Return": 15,
      "ret.fee(requestedFeeBps; idx not decoded)": 15,
    });
  }, 60_000);

  it("(3) 10,000 seeded mutations of real fills: no stored price/size/side/maker difference; every error-vs-null split is the indexer decoding what the matcher refuses", async () => {
    const r = rng(20261212);
    const t: Tally = {};
    const lenient: string[] = [];
    const mism: string[] = [];
    const reals = devnet.calls.map((c) => ({ c, bytes: b58(c.data) })).filter((x) => x.bytes[0] === 0 || x.bytes[0] === 3).map((x) => ({ ...x, call: sdkDecodeCall(x.bytes) }));
    expect(enc58(reals[0].bytes)).toBe(reals[0].c.data);
    // a call whose matcher ctx still holds its own (real, fee-bit carrying) return mutates that return half the time
    const ctxByAddr = new Map(devnet.ctxReturns.map((c) => [c.ctx, hex(c.hex64)]));
    const realReturnOf = (c: (typeof devnet.calls)[number], call: Call): Uint8Array | null => {
      const b = ctxByAddr.get(c.ctx);
      const d = b ? decodeMatcherReturn(b) : null;
      return d && d.reqId === call.reqId && d.lpAccountId === call.lpAccountId ? b! : null;
    };
    let realReturnBases = 0;
    const kinds: Record<string, number> = {};
    const N = 10_000;
    for (let i = 0; i < N; i++) {
      const { c, bytes, call } = reals[Math.floor(r() * reals.length)];
      const onReturn = !call.batch && r() < 0.5;
      if (!onReturn) {
        const m = mutate(r, bytes, false);
        kinds[`call:${m.kind.replace(/^max:leg\d+\./, "max:leg.")}`] = (kinds[`call:${m.kind.replace(/^max:leg\d+\./, "max:leg.")}`] ?? 0) + 1;
        const { idx, sdk } = diffCall(t, m.bytes, lenient, `call:${m.kind}`);
        if (idx && !sdk) {
          // lenient: the indexer read a call the matcher refuses. Its fields must be the unmutated prefix decode, not garbage.
          bump(t, "lenient.fieldsFromIntactPrefix", m.kind.startsWith("cut") && JSON.stringify(idx, big) === JSON.stringify(decodeMatcherCall(bytes), big)
            || !m.kind.startsWith("cut"));
        }
        const rd = c.returnData ? { programId: MATCHER, data: Uint8Array.from(Buffer.from(c.returnData.b64, "base64")) } : undefined;
        const base: Case = { callB58: c.data, callBytes: bytes, isBatch: call.batch, ctx: call.batch ? null : acceptedReturn(call, call.legs[0], r() < 0.5), returnData: rd, wire: wireOf(call) };
        await diffRows(t, { ...base, callB58: enc58(m.bytes), callBytes: m.bytes }, mism, `call:${m.kind}`, base);
      } else {
        const realRet = realReturnOf(c, call);
        const useReal = realRet !== null && r() < 0.5;
        if (useReal) realReturnBases++;
        const m = mutate(r, useReal ? realRet! : acceptedReturn(call, call.legs[0], r() < 0.5), true);
        kinds[`ret:${m.kind}`] = (kinds[`ret:${m.kind}`] ?? 0) + 1;
        diffReturn(t, m.bytes, lenient, `ret:${m.kind}`);
        await diffRows(t, { callB58: c.data, callBytes: bytes, isBatch: false, ctx: m.bytes, wire: wireOf(call) }, mism, `ret:${m.kind}`);
      }
    }
    const lenientByKind: Record<string, number> = {};
    for (const k of lenient) { const key = k.replace(/cut\d/, "cut").replace(/max:leg\d+\./, "max:leg."); lenientByKind[key] = (lenientByKind[key] ?? 0) + 1; }
    report.mutations = { n: N, seed: 20261212, realFillsSampled: reals.length, realReturnBases, kinds, tally: t, lenientByKind, rowMismatches: mism.slice(0, 50), rowMismatchCount: mism.length };
    // fee bits and the strict v1 gate split on every mutated REAL return (see test 2); everything stored must agree
    const stored = Object.entries(t).filter(([k, v]) => v.mismatch > 0 && k !== "errorVsNull" && !k.startsWith("ret.fee(") && k !== "sdkStrictV1Gate.rejectsV2Return");
    expect(stored).toEqual([]);
    // every error-vs-null split is the indexer decoding a call the matcher refuses (never the reverse)
    expect(t["errorVsNull:idxNullSdkOk"]).toBeUndefined();
    expect(Object.keys(lenientByKind).every((k) => k.startsWith("call:"))).toBe(true);
  }, 120_000);

  it("probe (not a listed mutation): a matching return with a flag bit outside KNOWN_FLAGS_V2 is exact to the indexer, invalid to the SDK", async () => {
    const real = devnet.calls.map((c) => ({ c, bytes: b58(c.data) })).find((x) => x.bytes[0] === 0)!;
    const call = sdkDecodeCall(real.bytes);
    const ret = acceptedReturn(call, call.legs[0], true);
    ret[4] |= 0x08; // flags bit 3: outside MATCHER_RETURN_KNOWN_FLAGS_V2 (valid, partial_ok, rejected, backing cap, requested fee)
    const c: Case = { callB58: real.c.data, isBatch: false, ctx: ret, wire: wireOf(call) };
    const [idx] = await idxRows(c);
    const [sdk] = sdkRows(c);
    report.probeUnknownFlag = { idx, sdk };
    // Unreachable on chain: the wrapper refuses a return with an unknown flag bit (percolator-prog validate_matcher_return
    // KNOWN_FLAGS) and the whole TradeCpi reverts, ctx write included, so no successful tx's req_id ever pairs with it.
    expect(idx).toMatchObject({ kind: "fill", exact: true, size: abs(call.legs[0].reqSize / 2n) });
    expect(sdk).toMatchObject({ kind: "fill", exact: false, size: abs(call.legs[0].reqSize) });
    if (process.env.MFSDK_REPORT) writeFileSync(process.env.MFSDK_REPORT, JSON.stringify(report, big, 1));
  });
});
