/**
 * Adapters INTO the decoder: a `getParsedTransaction` / `getTransaction(..., { encoding: "jsonParsed" })` result becomes a
 * `LeanTx`, and a state map becomes a `StateReader`. Everything is tolerant of the shapes the indexer's other paths already
 * see (string or PublicKey keys, `{ pubkey, signer }` account-key objects, parsed system/token instructions without `data`).
 */
import type { AccountSnap, LeanIx, LeanTopIx, LeanTx, StateReader, TokenDelta } from "./types.js";

const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const B58_INDEX = new Map<string, number>([...B58].map((c, i) => [c, i]));
/** base58 -> bytes; null on a character outside the alphabet. (Local: this module must not pull in @percolatorct/shared, whose
 *  import validates NETWORK / PROGRAM_ID env and would make a pure decoder unusable in scripts and fixture tests.) */
export function decodeBase58(str: string): Uint8Array | null {
  let zeros = 0;
  while (zeros < str.length && str[zeros] === "1") zeros++;
  const bytes: number[] = [];
  for (let i = zeros; i < str.length; i++) {
    const v = B58_INDEX.get(str[i]);
    if (v === undefined) return null;
    let carry = v;
    for (let j = 0; j < bytes.length; j++) {
      carry += bytes[j] * 58;
      bytes[j] = carry & 0xff;
      carry >>= 8;
    }
    while (carry > 0) {
      bytes.push(carry & 0xff);
      carry >>= 8;
    }
  }
  const out = new Uint8Array(zeros + bytes.length);
  for (let i = 0; i < bytes.length; i++) out[zeros + i] = bytes[bytes.length - 1 - i];
  return out;
}

type KeyLike = string | { toBase58?: () => string; pubkey?: unknown } | null | undefined;

export function keyString(k: KeyLike | unknown): string | null {
  if (!k) return null;
  if (typeof k === "string") return k;
  if (typeof k === "object") {
    const o = k as { toBase58?: () => string; pubkey?: unknown };
    if (typeof o.toBase58 === "function") return o.toBase58();
    if (o.pubkey) return keyString(o.pubkey);
  }
  return null;
}

interface ParsedIxLike {
  programId?: unknown;
  accounts?: unknown[];
  data?: unknown;
  stackHeight?: number | null;
  parsed?: unknown;
}

function toIx(raw: ParsedIxLike): LeanIx {
  const programId = keyString(raw.programId) ?? "";
  const accounts = (raw.accounts ?? []).map((a) => keyString(a) ?? "");
  let data: Uint8Array = new Uint8Array(0);
  // A PartiallyDecoded instruction carries base58 `data`; a ParsedInstruction (system / token) carries `parsed` instead.
  if (typeof raw.data === "string" && raw.data.length > 0) data = decodeBase58(raw.data) ?? new Uint8Array(0);
  const ix: LeanIx = { programId, accounts, data, stackHeight: typeof raw.stackHeight === "number" ? raw.stackHeight : null };
  const p = raw.parsed as { type?: unknown; info?: unknown } | undefined;
  if (p && typeof p === "object" && typeof p.type === "string" && p.info && typeof p.info === "object") ix.parsed = { type: p.type, info: p.info as Record<string, unknown> };
  return ix;
}

export interface ParsedTxResponseLike {
  slot: number;
  blockTime?: number | null;
  transaction: { message: { accountKeys: unknown[]; instructions: ParsedIxLike[] } };
  meta?: {
    err?: unknown;
    logMessages?: string[] | null;
    innerInstructions?: Array<{ index: number; instructions?: ParsedIxLike[] }> | null;
    /** v0 transactions: the addresses an address lookup table resolved, in key order after the static keys (writable, then readonly) */
    loadedAddresses?: { writable?: unknown[] | null; readonly?: unknown[] | null } | null;
    preTokenBalances?: Array<{ accountIndex: number; mint: string; owner?: string; uiTokenAmount: { amount: string } }> | null;
    postTokenBalances?: Array<{ accountIndex: number; mint: string; owner?: string; uiTokenAmount: { amount: string } }> | null;
  } | null;
}

export function leanTxFromParsed(signature: string, resp: ParsedTxResponseLike): LeanTx {
  const rawKeys = resp.transaction.message.accountKeys;
  const keys = rawKeys.map((k) => keyString(k) ?? "");
  // A v0 transaction's token-balance `accountIndex` counts the lookup-table addresses after the static keys. `jsonParsed` already
  // lists them in `accountKeys` (source "lookupTable"); the other encodings do not, and then they come from `meta.loadedAddresses`.
  const alreadyResolved = rawKeys.some((k) => k && typeof k === "object" && (k as { source?: string }).source === "lookupTable");
  if (!alreadyResolved && resp.meta?.loadedAddresses) {
    for (const k of [...(resp.meta.loadedAddresses.writable ?? []), ...(resp.meta.loadedAddresses.readonly ?? [])]) keys.push(keyString(k) ?? "");
  }
  const signers = rawKeys.flatMap((k, i) => (k && typeof k === "object" && (k as { signer?: boolean }).signer ? [keys[i]] : []));
  const inner = new Map<number, LeanIx[]>();
  for (const g of resp.meta?.innerInstructions ?? []) inner.set(g.index, (g.instructions ?? []).map(toIx));
  const instructions: LeanTopIx[] = resp.transaction.message.instructions.map((raw, i) => ({
    ...toIx(raw),
    stackHeight: 1,
    inner: inner.get(i) ?? [],
  }));
  const tokenDeltas = new Map<string, TokenDelta>();
  const bal = (list: NonNullable<NonNullable<ParsedTxResponseLike["meta"]>["preTokenBalances"]> | null | undefined, which: "pre" | "post") => {
    for (const b of list ?? []) {
      const addr = keys[b.accountIndex];
      if (!addr) continue;
      const cur = tokenDeltas.get(addr) ?? { mint: b.mint, owner: b.owner ?? null, pre: 0n, post: 0n };
      cur[which] = BigInt(b.uiTokenAmount.amount);
      tokenDeltas.set(addr, cur);
    }
  };
  bal(resp.meta?.preTokenBalances, "pre");
  bal(resp.meta?.postTokenBalances, "post");
  return {
    signature,
    slot: resp.slot,
    blockTime: resp.blockTime ?? null,
    failed: !!resp.meta?.err,
    feePayer: keys[0] || null,
    signers,
    instructions,
    tokenDeltas,
    logs: Array.isArray(resp.meta?.logMessages) ? resp.meta!.logMessages! : null,
  };
}

/** `StateReader` over `{ [pubkey]: { pre, post } }` with base64 account data (the fixture format of tests/fixtures/lean). */
export function stateReaderFromBase64(states: Record<string, { pre?: { data: string } | null; post?: { data: string } | null }> | null | undefined): StateReader {
  const dec = (a: { data: string } | null | undefined): Uint8Array | null | undefined =>
    a === undefined ? undefined : a === null ? null : new Uint8Array(Buffer.from(a.data, "base64"));
  return (pubkey) => {
    const s = states?.[pubkey];
    if (!s) return undefined;
    const snap: AccountSnap = { pre: dec(s.pre), post: dec(s.post) };
    return snap;
  };
}
