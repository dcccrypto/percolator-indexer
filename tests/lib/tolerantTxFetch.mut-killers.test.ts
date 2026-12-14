// Mutation killers for src/lib/tolerantTxFetch.ts (J-20261214-IDX-REPORT-TOLERANTTXFETCHORDERMUT, measured on 2f59d14).
// Mutant M09 (txSignature reads the LAST signature instead of signatures[0]) survived every test that imports the
// fetcher: all fakes carry a single signature. A transaction with a co-signer is then "not requested" -> TxPairingError
// -> the cursor is held on every poll, so the slab's later trades are never indexed during catch-up.
// In-memory fetchers only (no Connection, no network). Fake timers are a guard only: these paths set no timer today.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { fetchParsedTxsTolerant, pairTxsBySignature, type TxFetcher } from "../../src/lib/tolerantTxFetch.js";

type Tx = { slot: number; transaction: { signatures: string[] } };
const tx = (slot: number, ...signatures: string[]): Tx => ({ slot, transaction: { signatures } });
const retry = <R>(fn: () => Promise<R>): Promise<R> => fn();
const V2 = Object.assign(new Error("Transaction version (2) is not supported by the requesting client"), { code: -32015 });

beforeEach(() => { vi.useFakeTimers(); });
afterEach(() => { vi.useRealTimers(); });

describe("multi-signer transactions are paired by signatures[0] (M09)", () => {
  it("batch path: reordered answer of fee-payer + co-signer txs lands at each tx's own id", async () => {
    const c: TxFetcher<Tx> = {
      async getParsedTransactions() { return [tx(2, "B", "cosigner"), tx(1, "A", "cosigner")]; },
      async getParsedTransaction() { throw new Error("per-signature path must not run"); },
    };
    const r = await fetchParsedTxsTolerant(c, ["A", "B"], retry);
    expect(r).toMatchObject({ failed: false, skipped: [] });
    expect(r.txs.map((t) => t?.slot)).toEqual([1, 2]);
  });

  it("per-signature fan-out: a co-signed tx is read, not held as unpaired", async () => {
    const c: TxFetcher<Tx> = {
      async getParsedTransactions() { throw V2; },
      async getParsedTransaction(sig) { return tx(sig === "A" ? 1 : 2, sig, "cosigner"); },
    };
    const r = await fetchParsedTxsTolerant(c, ["A", "B"], retry);
    expect(r).toMatchObject({ failed: false, skipped: [] });
    expect(r.txs.map((t) => t?.slot)).toEqual([1, 2]);
  });

  it("a requested co-signer signature never pairs a tx whose id is another signature", () => {
    expect(() => pairTxsBySignature(["cosigner"], [tx(1, "A", "cosigner")])).toThrow(/not requested/);
  });
});
