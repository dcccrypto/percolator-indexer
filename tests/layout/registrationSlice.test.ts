import { beforeEach, describe, expect, it, vi } from "vitest";
import { PublicKey } from "@solana/web3.js";
import { LAYOUTS_BY_VERSION, LAYOUT_V22_VARIANT_B, LAYOUT_V22_VARIANT_C, SAME_VERSION_MARKET_ROWS, V17_ASSET_ORACLE_PROFILE_LEN } from "@percolatorct/sdk";
import { discoverV17Markets, V17_REGISTRATION_SLICE_LEN } from "../../src/v17/discovery.js";
import { readMarketGroupFields, registrationSliceLenFor, resetUnknownLayoutState } from "../../src/layout/resolve.js";
import { assetGenerationOf, noteMarketLayout, resetMarketLayoutNotes } from "../../src/layout/marketVersions.js";
import { ASSET_STATE_MARKET_ID_OFF } from "../../src/layout/marketVersions.js";
import { LAYOUT_V21, LAYOUT_V22, buildMarket, stampHeader } from "../helpers/v22Fixtures.js";

const PROGRAM = new PublicKey("11111111111111111111111111111111");

// Distinct 32-byte keys from a counter: these tests only need unique, base58-round-trippable
// keys, and Keypair.generate() (ed25519) cost 3-18 ms each under load, ~25 of them per run.
let keySeq = 0;
const pk = (): PublicKey => {
  const b = new Uint8Array(32);
  new DataView(b.buffer).setUint32(0, ++keySeq, true);
  b[31] = 0xa5;
  return new PublicKey(b);
};

/** getProgramAccounts that honours dataSlice exactly like an RPC node does. */
function slicingConn(accts: Array<{ key: PublicKey; data: Uint8Array }>, forceLen?: number) {
  return {
    getProgramAccounts: vi.fn(async (_p: PublicKey, o: { dataSlice?: { offset: number; length: number } }) =>
      accts.map((a) => {
        const len = forceLen ?? o.dataSlice?.length;
        return { pubkey: a.key, account: { data: Buffer.from(len === undefined ? a.data : a.data.subarray(0, len)), space: a.data.length } };
      })),
  } as never;
}

beforeEach(() => { resetUnknownLayoutState(); resetMarketLayoutNotes(); });

describe("light registration slice covers every layout VERSION", () => {
  it("is the max over the SDK table, with no literal: v2.1 1,862 B, default v2.2 1,894 B (592 + 790 + 512); slice stays 1,910 to cover live 806-byte headers", () => {
    expect(registrationSliceLenFor(LAYOUT_V21)).toBe(592 + 758 + 512); // 1,862: the figure #226 pinned
    expect(registrationSliceLenFor(LAYOUT_V22)).toBe(592 + 790 + 512); // 1,894 (variant D)
    expect(V17_ASSET_ORACLE_PROFILE_LEN).toBe(512);
    const all = [...LAYOUTS_BY_VERSION.values(), ...(SAME_VERSION_MARKET_ROWS.get(19) ?? [LAYOUT_V22_VARIANT_B, LAYOUT_V22_VARIANT_C])];
    expect(V17_REGISTRATION_SLICE_LEN).toBe(Math.max(...all.map(registrationSliceLenFor)));
    expect(V17_REGISTRATION_SLICE_LEN).toBeGreaterThanOrEqual(1910);
    expect(V17_REGISTRATION_SLICE_LEN).toBeLessThan(4059); // still much smaller than the smallest v2.2 market
  });

  for (const [name, layout] of [["v2.1", LAYOUT_V21], ["v2.2 D", LAYOUT_V22], ["v2.2 B (live 4059)", LAYOUT_V22_VARIANT_B]] as const) {
    it(`${name}: a sliced one-slot market registers with the SAME fields as the whole account (oracle authority, vault)`, async () => {
      const authority = pk();
      const data = buildMarket(layout, { slots: 1, vault: 4_000_000n, insurance: 7n, oracleAuthority: authority, markEwmaE6: 123n });
      const m = { key: pk(), data };
      const [light] = await discoverV17Markets(slicingConn([m]), PROGRAM, undefined, { light: true });
      const [full] = await discoverV17Markets(slicingConn([m]), PROGRAM);
      expect(light.config.oracleAuthority.toBase58()).toBe(authority.toBase58());
      expect(light.config.oracleAuthority.toBase58()).toBe(full.config.oracleAuthority.toBase58());
      expect(light.engine.vault).toBe(4_000_000n);
      expect(light.engine.vault).toBe(full.engine.vault);
      expect(light.engine.insuranceFund.balance).toBe(full.engine.insuranceFund.balance);
    });
  }

  it("the slice is a strict prefix of a 4,107 B default v2.2 one-slot market", () => {
    expect(buildMarket(LAYOUT_V22, { slots: 1 }).length).toBe(1382 + 2725); // 4,107
    expect(buildMarket(LAYOUT_V22, { slots: 5 }).length).toBe(1382 + 5 * 2725); // 15,007
  });

  it("NEGATIVE CONTROL: a slice that ends before the asset-0 oracle authority registers a ZERO authority", async () => {
    const authority = pk();
    const m = { key: pk(), data: buildMarket(LAYOUT_V22, { slots: 1, oracleAuthority: authority }) };
    // D authority sits at 1382+120=1502; 1,500 B cuts it. (The old v2.1-sized 1,862 B slice
    // still contains the D/B authority bytes; padding to RPC `space` would also restore it.)
    const [cut] = await discoverV17Markets(slicingConn([m], 1500), PROGRAM, undefined, { light: true });
    expect(cut.config.oracleAuthority.toBase58()).not.toBe(authority.toBase58());
    // ... and the slice the code now uses does not.
    const [ok] = await discoverV17Markets(slicingConn([m]), PROGRAM, undefined, { light: true });
    expect(ok.config.oracleAuthority.toBase58()).toBe(authority.toBase58());
  });

  it("asset0ProfileOff is set from a slice that holds the profile but no whole slot (the pre-fix code returned null)", () => {
    const data = buildMarket(LAYOUT_V22, { slots: 1 }).subarray(0, V17_REGISTRATION_SLICE_LEN);
    expect(readMarketGroupFields(data, "t").asset0ProfileOff).toBe(1382);
    expect(readMarketGroupFields(data, "t").geometry.slotCount).toBe(0);
  });
});

describe("the v2.2 market lengths (4,107 / 6,832 / 9,557 / 12,282 / 15,007 by capacity) and the other v2.2 account kinds", () => {
  // default LAYOUT_V22 is variant D (engine 514e416d): 592 + 790 + n * 2725
  const LENS = [4_107, 6_832, 9_557, 12_282, 15_007];

  for (const [i, len] of LENS.entries()) {
    it(`capacity ${i + 1} = ${len} B: built from the SDK table, discovered by the full AND the light pass with identical registration fields`, async () => {
      const authority = pk();
      const data = buildMarket(LAYOUT_V22, { slots: i + 1, vault: 1_234n, oracleAuthority: authority });
      expect(data.length).toBe(len);
      const m = { key: pk(), data };
      const [full] = await discoverV17Markets(slicingConn([m]), PROGRAM);
      const [light] = await discoverV17Markets(slicingConn([m]), PROGRAM, undefined, { light: true });
      for (const d of [full, light]) {
        expect(d.config.oracleAuthority.toBase58()).toBe(authority.toBase58());
        expect(d.engine.vault).toBe(1_234n);
      }
      expect(readMarketGroupFields(data, "t").geometry.slotCount).toBe(i + 1);
    });
  }

  it("the light slice (1,910 B) is shorter than the smallest live or default v2.2 market (4,043 / 4,059 / 4,107) and than the smallest v2.1 slab, so it is always a strict prefix", () => {
    expect(V17_REGISTRATION_SLICE_LEN).toBe(1_910);
    expect(V17_REGISTRATION_SLICE_LEN).toBeLessThan(4_043);
    expect(registrationSliceLenFor(LAYOUT_V21)).toBe(1_862);
    expect(V17_REGISTRATION_SLICE_LEN).toBeLessThan(buildMarket(LAYOUT_V21, { slots: 1 }).length);
  });

  it("accounts of the other v2.2 kinds are not markets: the G9 allowlist (kind 15, 2,080 B), bond tranche, insurance units, a portfolio never register", async () => {
    const kinds: Array<[string, number, number]> = [["g9 allowlist", 15, 2_080], ["bond tranche", 11, 16 + 128], ["bond position", 12, 16 + 96], ["insurance units", 13, 16 + 192], ["portfolio", 2, LAYOUT_V22.portfolio.accountLen]];
    for (const [name, kind, len] of kinds) {
      const a = { key: pk(), data: stampHeader(new Uint8Array(len), kind, 19) };
      expect(await discoverV17Markets(slicingConn([a]), PROGRAM), name).toEqual([]);
    }
  });
});

function withGeneration(d: Uint8Array, layout: { marketGroupOff: number; marketGroupLen: number; assetSlotStride: number; wrapperSlotLen: number }, i: number, gen: bigint): Uint8Array {
  const off = layout.marketGroupOff + layout.marketGroupLen + i * layout.assetSlotStride + layout.wrapperSlotLen + ASSET_STATE_MARKET_ID_OFF;
  new DataView(d.buffer, d.byteOffset).setBigUint64(off, gen, true);
  return d;
}

describe("light discovery uses RPC space to tile and never overwrites generations with zeros", () => {
  it("a live 4,059 B variant-B market with space: light pass tiles vault/oracle as B and keeps a prior generation", async () => {
    const authority = pk();
    const data = withGeneration(
      buildMarket(LAYOUT_V22_VARIANT_B, { slots: 1, vault: 9n, insurance: 3n, oracleAuthority: authority }),
      LAYOUT_V22_VARIANT_B,
      0,
      42n,
    );
    expect(data.length).toBe(4_059);
    const slab = pk();
    noteMarketLayout(slab.toBase58(), data);
    expect(assetGenerationOf(slab.toBase58(), 0)).toBe(42n);
    const [light] = await discoverV17Markets(slicingConn([{ key: slab, data }]), PROGRAM, undefined, { light: true });
    expect(light.engine.vault).toBe(9n);
    expect(light.engine.insuranceFund.balance).toBe(3n);
    expect(light.config.oracleAuthority.toBase58()).toBe(authority.toBase58());
    expect(assetGenerationOf(slab.toBase58(), 0)).toBe(42n);
  });

  it("a 1,910-byte VERSION 19 prefix with no space is skipped (fail closed), not guessed as D", async () => {
    const authority = pk();
    const full = buildMarket(LAYOUT_V22_VARIANT_B, { slots: 1, vault: 9n, oracleAuthority: authority });
    const conn = {
      getProgramAccounts: vi.fn(async (_p: PublicKey, o: { dataSlice?: { offset: number; length: number } }) => [{
        pubkey: pk(),
        account: { data: Buffer.from(full.subarray(0, o.dataSlice?.length ?? full.length)) },
      }]),
    } as never;
    expect(await discoverV17Markets(conn, PROGRAM, undefined, { light: true })).toEqual([]);
  });
});
