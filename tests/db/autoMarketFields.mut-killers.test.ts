/**
 * Killers for mutants of src/db/autoMarketFields.ts that tests/db/autoMarketFields.test.ts and
 * tests/services/StatsCollector.test.ts let through (J-20261214-IDX-REPORT-AUTOMARKETIMBPSMUT, base 7fd55fd).
 * These fields feed the auto-inserted `markets` row: initial_margin_bps -> max_leverage, creator -> deployer.
 *
 * Real bytes: four devnet v2.2 (VERSION 19) market accounts from program 6kpg2wi7… in tests/fixtures
 * (v22-markets-20261120 and v22-multiasset-markets-devnet-20261124). Their engine initial_margin_bps at
 * offset 686 is 1000, 1000, 1000 and 2000. maintenance_margin_bps at 678 is 500..1000, so a wrong offset is visible.
 */
import { describe, it, expect, vi } from "vitest";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  AddressLookupTableAccount,
  PublicKey,
  TransactionInstruction,
  TransactionMessage,
} from "@solana/web3.js";
import type { VersionedTransactionResponse } from "@solana/web3.js";
import {
  creatorFromCreationTx,
  resolveAutoMarketFields,
  v17InitialMarginBps,
  V17_INITIAL_MARGIN_BPS_OFF,
} from "../../src/db/autoMarketFields.js";
import { discoverV17Markets } from "../../src/v17/discovery.js";

const FIX = join(dirname(fileURLToPath(import.meta.url)), "../fixtures");
type FixMarket = { slab: string; data: string };
const realMarkets: FixMarket[] = [
  ...(JSON.parse(readFileSync(join(FIX, "v22-markets-20261120.fixture.json"), "utf8")).markets as FixMarket[]),
  ...(JSON.parse(readFileSync(join(FIX, "v22-multiasset-markets-devnet-20261124.fixture.json"), "utf8")).markets as FixMarket[]),
];
// Engine initial_margin_bps of each recorded account (read independently from the raw bytes, offset 686).
const EXPECTED_IM: Record<string, bigint> = {
  DZfeLdFFz3DMCKcBCtfpDSAq1Fnz4RHDoDtiNBFLc3o: 1000n,
  K6xMbo6GUNhhAf2Krrm6pUCiFj1qbdZPSnrXig1scHi: 2000n,
  "2xhsLP9NLkUMMsCsyzkHM9R1zsVU2V2vDo6v9WuPBzVw": 1000n,
  "869FCGZEEvqH56RN5KMBeGRL3QmerJ7d9Wniq1bstacd": 1000n,
};
const bytesOf = (m: FixMarket): Uint8Array => new Uint8Array(Buffer.from(m.data, "base64"));

/** The same bytes placed at a non-zero byteOffset inside a larger buffer, like a pooled Node Buffer. */
function atOffset(src: Uint8Array, pad: number): Uint8Array {
  const big = new Uint8Array(src.length + pad + 64);
  big.fill(0xee); // garbage before the view: a read that ignores byteOffset lands in here
  big.set(src, pad);
  return big.subarray(pad, pad + src.length);
}

const WRAPPER = new PublicKey("ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB");
const SYSTEM = new PublicKey("11111111111111111111111111111111");
let keyCounter = 0;
const pk = (): PublicKey => {
  const b = new Uint8Array(32);
  new DataView(b.buffer).setUint32(0, 0xb17c0de5, false);
  new DataView(b.buffer).setUint32(28, ++keyCounter, false);
  return new PublicKey(b);
};

describe("v17InitialMarginBps on real devnet v2.2 slab bytes", () => {
  it("reads 1000/1000/1000/2000 bps at 686 on all four recorded accounts", () => {
    expect(realMarkets).toHaveLength(4);
    for (const m of realMarkets) {
      expect(V17_INITIAL_MARGIN_BPS_OFF).toBe(686);
      expect(v17InitialMarginBps(bytesOf(m), m.slab)).toBe(EXPECTED_IM[m.slab]);
    }
  });

  // M16: DataView built on data.buffer without byteOffset. web3 hands getAccountInfo data as a Node Buffer,
  // and a 4,059-byte slab decoded from base64 is carved out of Node's shared pool (byteOffset != 0).
  it("respects the byteOffset of a Buffer/subarray view (pooled Buffer from getAccountInfo)", () => {
    for (const m of realMarkets) {
      for (const pad of [8, 13, 1000]) {
        expect(v17InitialMarginBps(atOffset(bytesOf(m), pad), m.slab)).toBe(EXPECTED_IM[m.slab]);
      }
      const pooled = Buffer.from(m.data, "base64");
      expect(v17InitialMarginBps(pooled, m.slab)).toBe(EXPECTED_IM[m.slab]);
    }
  });

  // M19: account kind not enforced. Same real bytes with the header kind byte changed from Market (1)
  // must not yield a margin (a non-market wrapper account would be read as if it were a market).
  it("NULL when the wrapper header kind is not Market, even though the bytes at 686 are a real margin", () => {
    const silence = vi.spyOn(console, "error").mockImplementation(() => {});
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      for (const m of realMarkets) {
        const data = bytesOf(m);
        expect(data[10]).toBe(1);
        for (const kind of [0, 2, 3]) {
          data[10] = kind;
          expect(v17InitialMarginBps(data, m.slab)).toBeNull();
        }
      }
    } finally {
      silence.mockRestore();
      warn.mockRestore();
    }
  });

  // M12: a 1 bps margin is a positive value and must be returned (max_leverage 10000), not dropped to the
  // 10x fallback. Boundary pin on `v > 0n`, written into real slab bytes.
  it("returns 1 bps (the smallest positive margin) rather than NULL", () => {
    const data = bytesOf(realMarkets[0]);
    new DataView(data.buffer, data.byteOffset).setBigUint64(686, 1n, true);
    expect(v17InitialMarginBps(data)).toBe(1n);
  });
});

describe("deployer on real v2.2 discovery when nothing names a creator", () => {
  // M26b: the collateral mint used as a last-resort deployer (the pre-2026-10-01 bug). With no creation tx
  // (creator null) and a zero marketauth (discovery's header.admin), the row must get NULL (StatsCollector
  // then skips it), never the mint, which discovery carries in config.collateralMint.
  it("zero marketauth + no creator -> NULL deployer, not the collateral mint", async () => {
    const m = realMarkets[0];
    const data = bytesOf(m);
    data.fill(0, 16, 16 + 32); // WrapperConfigV17.marketauth (config +0)
    const conn = { getMultipleAccountsInfo: vi.fn(async () => [{ data: Buffer.from(data), owner: SYSTEM }]) } as never;
    const [market] = await discoverV17Markets(conn, SYSTEM, [new PublicKey(m.slab)]);
    expect(market).toBeDefined();
    const mint = (market as { config?: { collateralMint?: PublicKey } }).config?.collateralMint;
    expect(mint && !mint.equals(PublicKey.default)).toBe(true);
    const f = resolveAutoMarketFields(market as never, null);
    expect(f.deployer).toBeNull();
    // With the real marketauth left in, the fallback is that key (control).
    const [withAuth] = await discoverV17Markets(
      { getMultipleAccountsInfo: vi.fn(async () => [{ data: Buffer.from(bytesOf(m)), owner: SYSTEM }]) } as never,
      SYSTEM,
      [new PublicKey(m.slab)],
    );
    const auth = new PublicKey(bytesOf(m).subarray(16, 48)).toBase58();
    expect(resolveAutoMarketFields(withAuth as never, null).deployer).toBe(auth);
    expect(auth).not.toBe(mint!.toBase58());
  });
});

describe("creatorFromCreationTx: signer and lookup-table cases", () => {
  // M33: isAccountSigner -> isAccountWritable. A writable but unsigned first account is not the creator;
  // the fee payer is.
  it("a WRITABLE but unsigned first ix account is not the creator; the fee payer is", () => {
    const payer = pk();
    const firstAcct = pk();
    const slab = pk();
    const message = new TransactionMessage({
      payerKey: payer,
      recentBlockhash: SYSTEM.toBase58(),
      instructions: [
        new TransactionInstruction({
          programId: WRAPPER,
          keys: [
            { pubkey: firstAcct, isSigner: false, isWritable: true },
            { pubkey: slab, isSigner: false, isWritable: true },
          ],
          data: Buffer.from([0]),
        }),
      ],
    }).compileToV0Message();
    const tx = { slot: 1, blockTime: null, transaction: { message, signatures: [] }, meta: null, version: 0 } as unknown as VersionedTransactionResponse;
    expect(creatorFromCreationTx(tx, slab, WRAPPER)).toBe(payer.toBase58());
  });

  // M38: lookup-table keys ignored. In a v0 creation tx whose slab (and mint) come from an address lookup
  // table, the creator must still be the signing first account.
  it("v0 tx with the slab loaded from an address lookup table still returns the signing creator", () => {
    const creator = pk();
    const slab = pk();
    const mint = pk();
    const table = new AddressLookupTableAccount({
      key: pk(),
      state: { deactivationSlot: BigInt("18446744073709551615"), lastExtendedSlot: 0, lastExtendedSlotStartIndex: 0, addresses: [slab, mint] },
    });
    const message = new TransactionMessage({
      payerKey: creator,
      recentBlockhash: SYSTEM.toBase58(),
      instructions: [
        new TransactionInstruction({
          programId: WRAPPER,
          keys: [
            { pubkey: creator, isSigner: true, isWritable: true },
            { pubkey: slab, isSigner: false, isWritable: true },
            { pubkey: mint, isSigner: false, isWritable: false },
          ],
          data: Buffer.from([0]),
        }),
      ],
    }).compileToV0Message([table]);
    expect(message.addressTableLookups).toHaveLength(1);
    const tx = {
      slot: 1,
      blockTime: null,
      transaction: { message, signatures: [] },
      meta: { loadedAddresses: { writable: [slab], readonly: [mint] } },
      version: 0,
    } as unknown as VersionedTransactionResponse;
    expect(creatorFromCreationTx(tx, slab, WRAPPER)).toBe(creator.toBase58());
  });
});
