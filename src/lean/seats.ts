/**
 * Seats of the RiskController (percolator-lean Companions/PoolOrders.lean). A trader's portfolio in a pool belongs to a SEAT, the address
 * PDA ["seat", rcCfg, wallet] of the controller program, and a fill (op 14 FastFill) names the seat, not the wallet. So the wallet comes from somewhere else, and
 * wherever it comes from it is PROVEN here: the address derived from it must be the seat. One seat has one wallet for good, also after it was closed and opened again.
 * Pure functions: no database, no RPC, no state.
 */
import { PublicKey } from "@solana/web3.js";
import { keyAt, u64 } from "./layout.js";
import type { LeanIx, LeanTx } from "./types.js";

/** `[rcCfg, core, dex, market, lpPfl, rcPda, takerPfl, seat, rec, relayCfg, relayRoot, pusherSet, ixSysvar, source, price key(S) x 2..3]`, data `[14, key index x3, 0 x4, price x3 @8, limit @32, slot seen @40]` */
export const RC_FAST_FILL = { op: 14, dataLen: 48, minAccounts: 16, dexAccount: 2 } as const;

/** the ops that name a seat beside its wallet (or one of its trading keys, which the derivation then rules out): positions of [seat, rcCfg, who] */
const NAMES_WALLET: Readonly<Record<number, readonly [number, number, number]>> = {
  10: [0, 1, 2], 11: [0, 1, 2], 12: [0, 1, 2], 13: [1, 0, 2], 15: [0, 1, 2], 17: [0, 1, 2], 18: [7, 0, 9], 19: [0, 1, 2], 20: [0, 1, 2],
};
/** the seat account, 320 bytes (SeatOff) */
const SeatOff = { size: 320, magic: 0, owner: 16, rcfg: 48 } as const;
const MAGIC_SEAT = 0x54534c50; // "PLST"

const ED25519 = "Ed25519SigVerify111111111111111111111111111";
/** the one form of the Ed25519 instruction that the controller takes: one signature, key at 16, the 96-byte order at 112, all in the instruction itself */
const ED = { size: 208, head0: 0x0010ffff00300001n, head1: 0xffff00600070ffffn, key: 16, order: 112 } as const;
const ORDER_TAG = 0x31524544524f4c50n; // "PLORDER1"

export interface SeatOwner { seat: string; wallet: string }
export interface SignedOrder {
  /** who signed: the wallet, or a trading key of the seat */
  key: string;
  seat: string;
  number: bigint;
  qty: bigint;
  worst: bigint;
  buys: boolean;
  reduceOnly: boolean;
}

/** does this wallet's seat in the pool `rcCfg` have the address `seat`? */
export function isSeatOf(seat: string, rcProgram: string, rcCfg: string, wallet: string): boolean {
  try {
    return PublicKey.findProgramAddressSync([Buffer.from("seat"), new PublicKey(rcCfg).toBytes(), new PublicKey(wallet).toBytes()], new PublicKey(rcProgram))[0].toBase58() === seat;
  } catch { return false; } // not a key
}

/** every seat that a controller instruction of the list names together with its wallet */
export function seatsNamedIn(ixs: readonly LeanIx[], isRc: (ix: LeanIx) => boolean): SeatOwner[] {
  const out = new Map<string, SeatOwner>(), tried = new Set<string>();
  for (const ix of ixs) {
    const at = isRc(ix) ? NAMES_WALLET[ix.data[0]] : undefined;
    if (!at) continue;
    const [seat, rcCfg, wallet] = at.map((i) => ix.accounts[i]);
    if (!seat || !rcCfg || !wallet || out.has(seat) || tried.has(`${seat}|${wallet}`)) continue;
    tried.add(`${seat}|${wallet}`);
    if (isSeatOf(seat, ix.programId, rcCfg, wallet)) out.set(seat, { seat, wallet });
  }
  return [...out.values()];
}

/** the wallet and the pool that a seat account's bytes name, or null when they are not a seat's. Not proven yet (isSeatOf). */
export function walletInSeatAccount(b: Uint8Array): { wallet: string; rcCfg: string } | null {
  if (b.length !== SeatOff.size || new DataView(b.buffer, b.byteOffset, b.byteLength).getUint32(SeatOff.magic, true) !== MAGIC_SEAT) return null;
  return { wallet: keyAt(b, SeatOff.owner), rcCfg: keyAt(b, SeatOff.rcfg) };
}

/** The order that a FastFill of this transaction fills: always the Ed25519 instruction at index 0 (the controller reads it there, `signedOrder`), so one transaction fills one order. */
export function signedOrder(tx: LeanTx): SignedOrder | null {
  const ix = tx.instructions[0], d = ix?.data;
  if (!ix || ix.programId !== ED25519 || d.length !== ED.size || u64(d, 0) !== ED.head0 || u64(d, 8) !== ED.head1 || u64(d, ED.order) !== ORDER_TAG) return null;
  const o = ED.order, flags = u64(d, o + 64);
  return { key: keyAt(d, ED.key), seat: keyAt(d, o + 8), number: u64(d, o + 40), qty: u64(d, o + 48), worst: u64(d, o + 56), buys: (flags & 1n) === 1n, reduceOnly: (flags & 2n) === 2n };
}
