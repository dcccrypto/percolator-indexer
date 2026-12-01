import { describe, it, expect } from "vitest";
import { MessageV0, PublicKey, type VersionedTransactionResponse } from "@solana/web3.js";
import {
  decodeLpVaultEvents,
  normalizeRpcTransaction,
  LP_VAULT_TAG,
  TOKEN_PROGRAM_ID,
} from "../../src/lpVault/decoder.js";

/**
 * v0 transactions with address lookup tables (ALTs), run through
 * normalizeRpcTransaction -> decodeLpVaultEvents with no RPC.
 *
 * The other decoder tests only build a legacy Message or a MessageV1. Their
 * getAccountKeys ignores `meta.loadedAddresses`, so nothing checks the order
 * Solana uses for v0 account keys: static keys, then the writable lookup keys of
 * every table, then the readonly lookup keys of every table. If the writable and
 * readonly lookups are swapped, or the segments are reversed, an LP deposit or
 * redemption is stored under the wrong market, registry, lp_mint or user, or is
 * dropped. The store upserts with ignoreDuplicates, so the first wrong row stays.
 * Devnet has no v0+ALT LP transaction yet, so these fixtures are built here.
 */

const WRAPPER = new PublicKey("GnwdeQrAh4qzChJeVLrM21CXXWC1akjLH3DiijwzEEYZ");
const WRAPPERS = new Set([WRAPPER.toBase58()]);
const TOKEN = new PublicKey(TOKEN_PROGRAM_ID);
const BLOCKHASH = "11111111111111111111111111111111";

// Distinct deterministic keys (byte n repeated 32 times).
const k = (n: number): PublicKey => new PublicKey(new Uint8Array(32).fill(n));
const B = (p: PublicKey): string => p.toBase58();

const ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
/** Base58 encode, as the RPC returns inner-instruction data. */
function b58(bytes: number[]): string {
  let n = 0n;
  for (const b of bytes) n = n * 256n + BigInt(b);
  let s = "";
  while (n > 0n) {
    s = ALPHABET[Number(n % 58n)] + s;
    n /= 58n;
  }
  for (const b of bytes) {
    if (b !== 0) break;
    s = "1" + s;
  }
  return s;
}

function le(v: bigint, bytes: number): number[] {
  const out: number[] = [];
  for (let i = 0; i < bytes; i++) out.push(Number((v >> BigInt(8 * i)) & 0xffn));
  return out;
}

function response(
  message: MessageV0,
  meta: Record<string, unknown>,
  signatures: string[] = ["requestedSig"],
): VersionedTransactionResponse {
  return {
    slot: 4242,
    blockTime: 1_764_000_000,
    version: 0,
    transaction: { message, signatures },
    meta: { fee: 5000, preBalances: [], postBalances: [], ...meta },
  } as unknown as VersionedTransactionResponse;
}

// ── fixture 1: top-level DepositToLpVault, one ALT, 5 writable + 1 readonly lookup ──
//
// Static keys (0..5): depositor, source_token, depositor_lp_ata, wrapper, token, system
// ALT writable (6..10): market, registry, lp_mint, vault_token, ledger
// ALT readonly (11):    sibling_ledger
// The counts differ (5 vs 1), so a mutant that feeds the writable list twice fails
// web3's lookup-count check and throws.
const D = {
  depositor: k(1), source: k(2), lpAta: k(3), system: k(4),
  market: k(10), registry: k(11), lpMint: k(12), vaultToken: k(13), ledger: k(14),
  sibling: k(20), alt: k(90),
};
const DEPOSIT_AMOUNT = 2_500_000n;
const DEPOSIT_MINTED = 2_499_000n;
const DEPOSIT_DOMAIN = 7;

const depositMessage = (accountKeyIndexes = [0, 6, 7, 8, 2, 1, 9, 10, 4, 5, 11]): MessageV0 =>
  new MessageV0({
    header: { numRequiredSignatures: 1, numReadonlySignedAccounts: 0, numReadonlyUnsignedAccounts: 3 },
    staticAccountKeys: [D.depositor, D.source, D.lpAta, WRAPPER, TOKEN, D.system],
    recentBlockhash: BLOCKHASH,
    compiledInstructions: [
      {
        programIdIndex: 3,
        accountKeyIndexes,
        data: Uint8Array.from([LP_VAULT_TAG.DepositToLpVault, ...le(DEPOSIT_AMOUNT, 16), ...le(BigInt(DEPOSIT_DOMAIN), 2)]),
      },
    ],
    addressTableLookups: [{ accountKey: D.alt, writableIndexes: [0, 1, 2, 3, 4], readonlyIndexes: [5] }],
  });

const depositMeta = (over: Record<string, unknown> = {}) => ({
  err: null,
  loadedAddresses: { writable: [D.market, D.registry, D.lpMint, D.vaultToken, D.ledger], readonly: [D.sibling] },
  innerInstructions: [
    {
      index: 0,
      instructions: [
        // spl Transfer(source_token -> vault_token, amount), authority = depositor
        { programIdIndex: 4, accounts: [1, 9, 0], data: b58([3, ...le(DEPOSIT_AMOUNT, 8)]), stackHeight: 2 },
        // spl MintTo(lp_mint -> depositor_lp_ata, minted), authority = registry
        { programIdIndex: 4, accounts: [8, 2, 7], data: b58([7, ...le(DEPOSIT_MINTED, 8)]), stackHeight: 2 },
      ],
    },
  ],
  ...over,
});

const expectedDeposit = {
  signature: "requestedSig",
  ixIndex: 0,
  slot: 4242,
  blockTime: 1_764_000_000,
  kind: "deposit",
  programId: B(WRAPPER),
  market: B(D.market),
  registry: B(D.registry),
  user: B(D.depositor),
  lpMint: B(D.lpMint),
  collateralAtoms: DEPOSIT_AMOUNT,
  lpAmount: DEPOSIT_MINTED,
  domain: DEPOSIT_DOMAIN,
};

// ── fixture 2: ExecuteRedemption reached by CPI from a router, two ALTs, 3 writable + 3 readonly ──
//
// Static keys (0..9): cranker, redeemer_dest, redeemer (rent dest = the LP), escrow,
//                     vault_token, ledger, redemption, router, wrapper, token
// writable lookups, table A then table B (10..12): market | lp_mint, vault_authority
// readonly lookups, table A then table B (13..15): registry | sibling_ledger, oracle
// The counts are equal (3 vs 3), so feeding the writable list twice passes web3's
// count check and only the stored registry shows it. Which lookup accounts are
// writable is illustrative: the decoder ignores writability and reads positions only.
const R = {
  cranker: k(30), dest: k(31), redeemer: k(32), escrow: k(33), vaultToken: k(34), ledger: k(35),
  redemption: k(36), router: k(37),
  market: k(40), lpMint: k(41), vaultAuthority: k(42),
  registry: k(50), sibling: k(51), oracle: k(52),
  altA: k(91), altB: k(92),
};
const PAYOUT = 1_234_567n;
const SHARES_BURNED = 1_200_000n;
const EXEC_DOMAIN = 3;
// ExecuteRedemption accounts: 0 cranker 1 market 2 registry 3 redemption 4 lp_mint
// 5 escrow 6 vault_token 7 vault_authority 8 ledger 9 redeemer_dest 10 token
// 11 sibling_ledger 12 redeemer_rent_dest
const EXEC_ACCOUNTS = [0, 10, 13, 6, 11, 3, 4, 12, 5, 1, 9, 14, 2];

const executeMessage = (): MessageV0 =>
  new MessageV0({
    header: { numRequiredSignatures: 1, numReadonlySignedAccounts: 0, numReadonlyUnsignedAccounts: 3 },
    staticAccountKeys: [R.cranker, R.dest, R.redeemer, R.escrow, R.vaultToken, R.ledger, R.redemption, R.router, WRAPPER, TOKEN],
    recentBlockhash: BLOCKHASH,
    compiledInstructions: [
      { programIdIndex: 7, accountKeyIndexes: [8, ...EXEC_ACCOUNTS, 15], data: Uint8Array.from([1]) },
    ],
    addressTableLookups: [
      { accountKey: R.altA, writableIndexes: [4], readonlyIndexes: [9] },
      { accountKey: R.altB, writableIndexes: [0, 1], readonlyIndexes: [2, 3] },
    ],
  });

const executeMeta = (over: Record<string, unknown> = {}) => ({
  err: null,
  loadedAddresses: { writable: [R.market, R.lpMint, R.vaultAuthority], readonly: [R.registry, R.sibling, R.oracle] },
  innerInstructions: [
    {
      index: 0,
      instructions: [
        { programIdIndex: 8, accounts: EXEC_ACCOUNTS, data: b58([LP_VAULT_TAG.ExecuteRedemption, ...le(BigInt(EXEC_DOMAIN), 2)]), stackHeight: 2 },
        // spl Transfer(vault_token -> redeemer_dest, payout), authority = vault_authority
        { programIdIndex: 9, accounts: [4, 1, 12], data: b58([3, ...le(PAYOUT, 8)]), stackHeight: 3 },
        // spl Burn(escrow, lp_mint, shares), authority = vault_authority
        { programIdIndex: 9, accounts: [3, 11, 12], data: b58([8, ...le(SHARES_BURNED, 8)]), stackHeight: 3 },
      ],
    },
  ],
  ...over,
});

const expectedExecute = {
  signature: "requestedSig",
  ixIndex: 1000,
  slot: 4242,
  blockTime: 1_764_000_000,
  kind: "execute_redeem",
  programId: B(WRAPPER),
  market: B(R.market),
  registry: B(R.registry),
  user: B(R.redeemer),
  lpMint: B(R.lpMint),
  collateralAtoms: PAYOUT,
  lpAmount: SHARES_BURNED,
  domain: EXEC_DOMAIN,
};

describe("LP vault decoder: v0 account keys from address lookup tables", () => {
  it("top-level deposit: static keys, then writable lookups, then readonly lookups", () => {
    const tx = normalizeRpcTransaction("requestedSig", response(depositMessage(), depositMeta()));

    expect(tx.instructions).toHaveLength(1);
    const top = tx.instructions[0]!;
    expect(top.programId).toBe(B(WRAPPER));
    expect(top.accounts).toEqual(
      [D.depositor, D.market, D.registry, D.lpMint, D.lpAta, D.source, D.vaultToken, D.ledger, TOKEN, D.system, D.sibling].map(B),
    );
    expect(top.stackHeight).toBe(1);
    expect(top.inner.map((ix) => ix.accounts)).toEqual([
      [D.source, D.vaultToken, D.depositor].map(B),
      [D.lpMint, D.lpAta, D.registry].map(B),
    ]);
    expect(top.inner.map((ix) => ix.stackHeight)).toEqual([2, 2]);

    expect(decodeLpVaultEvents(tx, WRAPPERS)).toEqual([expectedDeposit]);
  });

  it("execute redemption reached by CPI, two lookup tables with equal writable/readonly counts", () => {
    const tx = normalizeRpcTransaction("requestedSig", response(executeMessage(), executeMeta()));

    const top = tx.instructions[0]!;
    expect(top.programId).toBe(B(R.router));
    expect(top.inner.map((ix) => ix.programId)).toEqual([B(WRAPPER), B(TOKEN), B(TOKEN)]);
    // The LP ix's stack height is what ties the Transfer and Burn to it.
    expect(top.inner.map((ix) => ix.stackHeight)).toEqual([2, 3, 3]);
    expect(top.inner[0]!.accounts).toEqual(
      [R.cranker, R.market, R.registry, R.redemption, R.lpMint, R.escrow, R.vaultToken, R.vaultAuthority, R.ledger, R.dest, TOKEN, R.sibling, R.redeemer].map(B),
    );

    expect(decodeLpVaultEvents(tx, WRAPPERS)).toEqual([expectedExecute]);
  });

  it("the event carries the requested signature, and a failed v0 tx yields no deposit", () => {
    const other = normalizeRpcTransaction("requestedSig", response(depositMessage(), depositMeta(), ["someOtherSig"]));
    expect(other.signature).toBe("requestedSig");
    expect(decodeLpVaultEvents(other, WRAPPERS).map((e) => e.signature)).toEqual(["requestedSig"]);

    const failed = normalizeRpcTransaction(
      "requestedSig",
      response(depositMessage(), depositMeta({ err: { InstructionError: [0, { Custom: 1 }] } })),
    );
    expect(failed.failed).toBe(true);
    expect(decodeLpVaultEvents(failed, WRAPPERS)).toEqual([]);
  });

  it("an account index past the last lookup key throws instead of shifting or blanking an account", () => {
    // 12 keys (0..11). Top level: index 12 would otherwise be dropped, leaving
    // 10 accounts, so the deposit would be skipped silently.
    const badTop = depositMessage([0, 6, 7, 8, 2, 1, 9, 10, 4, 5, 12]);
    expect(() => normalizeRpcTransaction("requestedSig", response(badTop, depositMeta()))).toThrow(/out of range/);

    // Inner: index 12 would otherwise become "" and match no token account.
    const badInner = depositMeta({
      innerInstructions: [
        { index: 0, instructions: [{ programIdIndex: 4, accounts: [1, 12, 0], data: b58([3, ...le(DEPOSIT_AMOUNT, 8)]), stackHeight: 2 }] },
      ],
    });
    expect(() => normalizeRpcTransaction("requestedSig", response(depositMessage(), badInner))).toThrow(/out of range/);
  });
});
