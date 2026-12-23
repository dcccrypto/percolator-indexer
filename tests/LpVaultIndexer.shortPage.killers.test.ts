/**
 * Killers for LpVaultIndexer.shortPage.test.ts (vacuity check J-20261222-IDX-REPORT-LPVAULTSHORTPAGEVACUITY).
 *
 * The existing test kills "stop after the first page", but two mutants of syncRegistry survive it:
 *  - M3: treat a short page as end-of-history when the follow-up `before` call fails (catch + break). The window is
 *    folded and the cursor committed past the signatures the failed call should have returned. Needs a short page
 *    AND a failing follow-up call; the existing test never fails an RPC call.
 *  - M2b: commit the cursor to the newest signature ENUMERATED (sigs[0]) instead of the newest one FOLDED. With a
 *    drain cap (maxSignaturesPerSync) smaller than the backlog, the cursor jumps past unread signatures. The
 *    existing test sets no drain cap. lp-vault-indexer-service.test.ts ("drains a backlog over several syncs") also
 *    kills M2b; this test adds the drain cap combined with a short page and its `before` follow-up.
 */
import { describe, expect, it, vi } from "vitest";

vi.mock("../src/lib/skippedSignatures.js", () => ({ recordSkippedSignatures: async () => undefined }));
vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, createLogger: () => ({ error: vi.fn(), warn: vi.fn(), info: vi.fn(), debug: vi.fn() }), captureException: vi.fn() };
});
// One deposit event per transaction (the decoder is not under test here).
vi.mock("../src/lpVault/decoder.js", () => ({
  decodeLpVaultEvents: (tx: { signature: string; user?: string }) =>
    tx.user
      ? [{ signature: tx.signature, ixIndex: 0, slot: 1, blockTime: null, kind: "deposit", programId: "PROG", market: null, registry: "REG", user: tx.user, lpMint: null, collateralAtoms: 100n, lpAmount: 100n, domain: null }]
      : [],
}));

import { LpVaultIndexer } from "../src/services/LpVaultIndexer.js";
import { MemoryLpVaultStore } from "../src/lpVault/store.js";
import type { LpVaultChain, RegistryInfo, SigInfo } from "../src/lpVault/chain.js";

const REG: RegistryInfo = { registry: "REG", programId: "PROG", market: "MKT", lpMint: "MINT" };

class ShortPageChain implements LpVaultChain {
  sigs: SigInfo[] = []; // oldest -> newest
  shortNext = false;
  /** Fail the next follow-up (`before`) page with a non-poison RPC error. */
  failNextBefore = false;
  async listRegistries() { return [REG]; }
  async getSignatures(_a: string, o: { until?: string; before?: string; limit: number }) {
    if (o.before && this.failNextBefore) { this.failNextBefore = false; throw new Error("fetch failed: 503 Service Unavailable"); }
    let list = [...this.sigs].reverse();
    if (o.before) { const i = list.findIndex((s) => s.signature === o.before); list = i < 0 ? [] : list.slice(i + 1); }
    if (o.until) { const i = list.findIndex((s) => s.signature === o.until); if (i >= 0) list = list.slice(0, i); }
    list = list.slice(0, o.limit);
    if (this.shortNext && !o.before && list.length >= 2) { this.shortNext = false; list = list.slice(0, Math.floor(list.length / 2)); }
    return list;
  }
  async getTransaction(sig: string) { return { signature: sig, user: "U" } as never; }
  async getClaim() { return { heldShares: 0n, pendingShares: 0n, contextSlot: 1 }; }
  add(sig: string) { this.sigs.push({ signature: sig, slot: this.sigs.length + 1, failed: false }); }
}

const folded = async (store: MemoryLpVaultStore) =>
  (await store.loadEvents("devnet", "REG", "U")).map((e: { signature: string }) => e.signature).sort();

describe("LpVaultIndexer short page: killers", () => {
  it("a failed follow-up page after a short page holds the cursor (no end-of-history on a pending RPC error)", async () => {
    const chain = new ShortPageChain();
    const store = new MemoryLpVaultStore();
    const ix = new LpVaultIndexer({ chain, store, network: "devnet", programIds: ["PROG"] });
    chain.add("s1");
    await ix.syncRegistry(REG); // cursor at s1
    for (const s of ["s2", "s3", "s4", "s5"]) chain.add(s);
    chain.shortNext = true; // first page [s5, s4]
    chain.failNextBefore = true; // the follow-up page that would bring [s3, s2] fails
    await expect(ix.syncRegistry(REG)).rejects.toThrow(/503/);
    expect(await store.loadCursor("devnet", "REG")).toBe("s1"); // nothing committed past the unread signatures
    await ix.syncRegistry(REG); // healthy node
    expect(await folded(store)).toEqual(["s1", "s2", "s3", "s4", "s5"]);
  });

  it("while draining a short-page backlog the cursor commits to the newest FOLDED signature, never past an unread one", async () => {
    const chain = new ShortPageChain();
    const store = new MemoryLpVaultStore();
    const ix = new LpVaultIndexer({ chain, store, network: "devnet", programIds: ["PROG"], maxSignaturesPerSync: 2 });
    chain.add("s1");
    await ix.syncRegistry(REG); // cursor at s1
    for (const s of ["s2", "s3", "s4", "s5"]) chain.add(s);
    chain.shortNext = true; // first page [s5, s4], follow-up [s3, s2]; only s2, s3 are folded this pass
    const r = await ix.syncRegistry(REG);
    expect(r.backlog).toBe(4);
    expect(r.signatures).toBe(2);
    expect(await store.loadCursor("devnet", "REG")).toBe("s3");
    for (let i = 0; i < 6; i++) await ix.syncRegistry(REG); // drain to quiet
    expect(await folded(store)).toEqual(["s1", "s2", "s3", "s4", "s5"]);
    expect(await store.loadCursor("devnet", "REG")).toBe("s5");
  });
});
