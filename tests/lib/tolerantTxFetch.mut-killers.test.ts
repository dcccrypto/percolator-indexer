// Mutation killers for src/lib/tolerantTxFetch.ts (J-20261214-IDX-REPORT-TOLERANTTXFETCHORDERMUT, base 2f59d14).
// Each test names the mutant it kills that tolerantTxFetch.batchOrder.test.ts and every other test importing the
// fetcher miss. In-memory fetchers only (no Connection, no network); fake timers so nothing can wait on a real clock.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { fetchParsedTxsTolerant, TxPairingError, type TxFetcher } from "../../src/lib/tolerantTxFetch.js";

type Tx = { slot: number; transaction: { signatures: string[] } };
const tx = (slot: number, ...signatures: string[]): Tx => ({ slot, transaction: { signatures } });
const retry = <R>(fn: () => Promise<R>): Promise<R> => fn();
const V2 = Object.assign(new Error("Transaction version (2) is not supported by the requesting client"), { code: -32015 });

function fetcher(batch: (sigs: string[]) => Promise<(Tx | null)[]>, single: (sig: string) => Promise<Tx | null>): TxFetcher<Tx> & { singles: string[] } {
  const singles: string[] = [];
  return {
    singles,
    getParsedTransactions: (sigs) => batch(sigs),
    async getParsedTransaction(sig) { singles.push(sig); return single(sig); },
  };
}

beforeEach(() => { vi.useFakeTimers(); });
afterEach(() => { vi.useRealTimers(); });

describe("fetchParsedTxsTolerant mutation killers", () => {
  it("multi-signer: a transaction is paired by signatures[0] (its id), not by a co-signer (sig-last-not-first)", async () => {
    // A fee payer + co-signer transaction: signatures[0] is the requested id, signatures[1] the co-signer's.
    const sigs = ["A", "B"];
    const c = fetcher(async () => [tx(2, "B", "cosigner"), tx(1, "A", "cosigner")], async () => null);
    const r = await fetchParsedTxsTolerant(c, sigs, retry);
    expect(r).toMatchObject({ failed: false, skipped: [] });
    expect(r.txs.map((t) => t?.slot)).toEqual([1, 2]);
  });

  it("an answer one LONGER than the request (extra null) is a pairing failure, held (length-check-removed)", async () => {
    const c = fetcher(async () => [tx(1, "A"), tx(2, "B"), null], async () => null);
    const r = await fetchParsedTxsTolerant(c, ["A", "B"], retry);
    expect(r).toMatchObject({ failed: true, skipped: [], txs: [null, null] });
    expect(r.error).toBeInstanceOf(TxPairingError);
  });

  it("fan-out: every signature is fetched one by one, the LAST one too, and kept at its own index (fanout-skips-last)", async () => {
    const sigs = ["A", "B", "C"];
    const slot: Record<string, number> = { A: 1, B: 2, C: 3 };
    const c = fetcher(async () => { throw V2; }, async (s) => tx(slot[s]!, s));
    const r = await fetchParsedTxsTolerant(c, sigs, retry);
    expect(c.singles).toEqual(sigs);
    expect(r).toMatchObject({ failed: false, skipped: [] });
    expect(r.txs.map((t) => t?.slot ?? null)).toEqual([1, 2, 3]);
  });

  it("fan-out: a failure mid fan-out still returns one entry per signature, null after the failure (fanout-err-short-txs)", async () => {
    const boom = new Error("bad params");
    const c = fetcher(async () => { throw V2; }, async (s) => { if (s === "B") throw boom; return tx(1, s); });
    const r = await fetchParsedTxsTolerant(c, ["A", "B", "C"], retry);
    expect(r).toMatchObject({ failed: true, error: boom });
    expect(r.txs).toHaveLength(3); // TolerantFetchResult.txs: "Same length and order as the input"
    expect(r.txs.map((t) => t?.transaction.signatures[0] ?? null)).toEqual(["A", null, null]);
  });
});
