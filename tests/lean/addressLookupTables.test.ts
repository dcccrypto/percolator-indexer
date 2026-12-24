/** v0 transactions: token balances of lookup-table accounts are indexed after the static keys (meta.loadedAddresses). */
import { describe, expect, it } from "vitest";
import { leanTxFromParsed } from "../../src/lean/tx.js";

const K = (s: string) => s.padEnd(43, "2");
const base = (extra: Record<string, unknown> = {}, keys: unknown[] = [K("Payer"), K("Static1")]) => ({
  slot: 1, blockTime: 1,
  transaction: { message: { accountKeys: keys, instructions: [] } },
  meta: {
    err: null,
    preTokenBalances: [{ accountIndex: 3, mint: K("Mint"), owner: K("Own"), uiTokenAmount: { amount: "10" } }],
    postTokenBalances: [{ accountIndex: 3, mint: K("Mint"), owner: K("Own"), uiTokenAmount: { amount: "25" } }],
    ...extra,
  },
});

describe("leanTxFromParsed with address lookup tables", () => {
  it("token balances of a lookup-table account (index past the static keys) are kept", () => {
    const tx = leanTxFromParsed("s", base({ loadedAddresses: { writable: [K("AltW")], readonly: [K("AltR")] } }) as any);
    expect([...tx.tokenDeltas.keys()]).toEqual([K("AltR")]); // index 3 = 2 static + writable[0] + readonly[0]
    expect(tx.tokenDeltas.get(K("AltR"))).toMatchObject({ pre: 10n, post: 25n });
  });
  it("writable lookup addresses come before readonly ones", () => {
    const b = base({ loadedAddresses: { writable: [K("AltW1"), K("AltW2")], readonly: [K("AltR")] } }) as any;
    b.meta.preTokenBalances[0].accountIndex = 2;
    b.meta.postTokenBalances[0].accountIndex = 2;
    expect([...leanTxFromParsed("s", b).tokenDeltas.keys()]).toEqual([K("AltW1")]);
  });
  it("jsonParsed keys that already list the lookup addresses are not appended twice", () => {
    const keys = [{ pubkey: K("Payer"), signer: true }, { pubkey: K("Static1") }, { pubkey: K("AltW"), source: "lookupTable" }, { pubkey: K("AltR"), source: "lookupTable" }];
    const tx = leanTxFromParsed("s", base({ loadedAddresses: { writable: [K("AltW")], readonly: [K("AltR")] } }, keys) as any);
    expect([...tx.tokenDeltas.keys()]).toEqual([K("AltR")]);
  });
  it("a legacy transaction (no loadedAddresses) is unchanged: an out-of-range index is dropped", () => {
    expect(leanTxFromParsed("s", base() as any).tokenDeltas.size).toBe(0);
  });
});
