/**
 * Differential test: indexer `decodePortfolio` (src/layout/portfolio.ts) vs SDK `parsePortfolioV17`
 * (@percolatorct/sdk, vendored tgz) vs an independent reader built here from the program's own struct.
 *
 * The indexer decoder is a projection over the SDK parser (same SDK instance), so an SDK offset bug would show up
 * in both and an indexer-vs-SDK compare alone could not see it. The third reader (PROG below) takes its offsets
 * only from the field lists of the program's repr(C) Pod structs, so every shared field is checked three ways:
 *
 *   wrapper header   prog rc23 a901ab01 src/v16_program.rs:113 (MAGIC), :152-154 (VERSION 19, KIND_PORTFOLIO 2),
 *                    :158 (HEADER_LEN 16), :4267-4277 (write_header: magic 0..8, version 8..10, kind 10)
 *   engine body      engine 3523d223 (= rc23 ENGINE_CI_SIBLING) src/v16.rs:33723-33760 PortfolioAccountV16Account
 *   provenance hdr   src/v16.rs:10257-10263 ProvenanceHeaderV16Account (market_group_id, portfolio_account_id, owner,
 *                    version u16, layout_discriminator u16; V16_LAYOUT_DISCRIMINATOR = 20 at :39)
 *   leg              src/v16.rs:33240-33263 PortfolioLegV16Account (217 B, all Pod byte arrays, align 1, no padding)
 *   leg decode       src/v16.rs:33401-33434 try_to_runtime: decode_bool / decode_side accept 0/1 only (:34989-35009)
 *   account length   prog rc23 src/v16_program.rs:870 PORTFOLIO_ACCOUNT_LEN == 10607, :7068 exact length required
 *
 * Inputs: (a) the committed portfolio fixtures (tests/fixtures/sdk/portfolio-v18-active-leg.json = v2.1, and the
 * tests/helpers/v22Fixtures buildPortfolio cases used by tests/layout/portfolio.test.ts); (b) 91 real devnet v2.2
 * portfolios (tests/fixtures/portfolio-v22/devnet-5ngg-portfolios.json.gz, slot and RPC inside, re-dump with
 * dump.mjs next to it); (c) seeded boundary mutations on real and synthetic accounts.
 */
import { describe, expect, it } from "vitest";
import { gunzipSync } from "node:zlib";
import { readFileSync } from "node:fs";
import { PublicKey } from "@solana/web3.js";
import { parsePortfolioV17, resolvePortfolioLayout, type PortfolioV17 } from "@percolatorct/sdk";
import { decodePortfolio, type DecodedPortfolio } from "../../src/layout/portfolio.js";
import { LAYOUT_V22, REAL_PORTFOLIO_V21, buildPortfolio } from "../helpers/v22Fixtures.js";

// ---------------------------------------------------------------------------------------------------------------
// PROG: offsets from the program struct field lists only (no SDK table). Sizes: Pod u8=1, U16=2, U32=4, U64=8,
// U128/I128=16, [u8;32]=32.
// ---------------------------------------------------------------------------------------------------------------
type F = readonly [name: string, size: number];
const offsets = (fields: readonly F[], base = 0): { off: Record<string, number>; len: number } => {
  const off: Record<string, number> = {};
  let o = base;
  for (const [n, s] of fields) { off[n] = o; o += s; }
  return { off, len: o - base };
};
const HEADER_LEN = 16; // v16_program.rs:158
const PROVENANCE: readonly F[] = [["market_group_id", 32], ["portfolio_account_id", 32], ["owner", 32], ["version", 2], ["layout_discriminator", 2]]; // v16.rs:10257-10263
const BODY_HEAD: readonly F[] = [ // v16.rs:33723-33743, up to legs
  ["provenance_header", 100], ["owner", 32], ["capital", 16], ["pnl", 16], ["reserved_pnl", 16],
  ["residual_crystallized_loss_atoms_total", 16], ["residual_spent_principal_atoms_total", 16], ["residual_received_atoms_total", 16],
  ["funding_long_paid_atoms_total", 16], ["funding_long_received_atoms_total", 16], ["funding_short_paid_atoms_total", 16],
  ["funding_short_received_atoms_total", 16], ["fee_credits", 16], ["cancel_deposit_escrow", 16], ["last_fee_slot", 8],
  ["active_bitmap", 8], // [V16PodU64; V16_ACTIVE_BITMAP_WORDS = (16+63)/64 = 1] (v16.rs:25)
];
const LEG: readonly F[] = [ // v16.rs:33240-33263
  ["active", 1], ["asset_index", 4], ["market_id", 8], ["side", 1], ["basis_pos_q", 16], ["a_basis", 16], ["k_snap", 16],
  ["f_snap", 16], ["k_rem_num", 16], ["f_rem_num", 16], ["kf_epoch_snap", 8], ["epoch_snap", 8], ["loss_weight", 16],
  ["b_snap", 16], ["b_rem", 16], ["b_epoch_snap", 8], ["b_stale", 1], ["stale", 1], ["band_epoch_snap", 8],
  ["band_liq_pending", 1], ["rent_snap", 16], ["rent_carry", 8],
];
const PV = offsets(PROVENANCE, HEADER_LEN);
const BH = offsets(BODY_HEAD, HEADER_LEN);
const LG = offsets(LEG);
const PROG = {
  accountLen: 10_607, // v16_program.rs:870
  legsOff: HEADER_LEN + BH.len,
  legStride: LG.len,
  legCount: 16, // V16_MAX_PORTFOLIO_ASSETS_N (v16.rs:20)
  version: 19,
  discriminator: 20,
  kindPortfolio: 2,
};

const u = (d: Uint8Array, o: number, n: number): bigint => { let v = 0n; for (let i = n - 1; i >= 0; i--) v = (v << 8n) | BigInt(d[o + i]); return v; };
const i128 = (d: Uint8Array, o: number): bigint => BigInt.asIntN(128, u(d, o, 16));
const key = (d: Uint8Array, o: number): string => new PublicKey(d.subarray(o, o + 32)).toBase58();
const wr = (d: Uint8Array, o: number, n: number, v: bigint): void => { let x = BigInt.asUintN(n * 8, v); for (let i = 0; i < n; i++) { d[o + i] = Number(x & 0xffn); x >>= 8n; } };

interface RefLeg {
  slot: number; active: boolean; assetIndex: number; marketId: bigint; side: number; basisPosQ: bigint; aBasis: bigint;
  kSnap: bigint; fSnap: bigint; kfEpochSnap: bigint; epochSnap: bigint; lossWeight: bigint; bSnap: bigint; bRem: bigint;
  bEpochSnap: bigint; bStale: boolean; stale: boolean; bandEpochSnap: bigint; bandLiqPending: boolean; rentSnap: bigint; rentCarry: bigint;
}
interface RefPortfolio {
  version: number; accountLen: number; legStride: number; marketGroupId: string; portfolioAccountId: string; provenanceOwner: string;
  owner: string; capital: bigint; pnl: bigint; reservedPnl: bigint; feeCredits: bigint; cancelDepositEscrow: bigint; lastFeeSlot: bigint;
  activeBitmap: bigint; legs: RefLeg[];
}
type Outcome<T> = { ok: true; v: T } | { ok: false; why: string };

/**
 * The program's STRUCTURAL decode: length, header, discriminator, field offsets, bool/side 0/1 strictness. It does not run
 * the program's semantic checks (bitmap == active flags / HiddenLeg, v16.rs:9129-9140; validate_active_leg :35193), so
 * many mutated legs below are ones the real program would refuse; they test the byte reads, not program acceptance.
 */
function progDecode(d: Uint8Array): Outcome<RefPortfolio> {
  if (d.length !== PROG.accountLen) return { ok: false, why: "len" };
  if (u(d, 0, 8) !== 0x5045_5243_5631_3600n || Number(u(d, 8, 2)) !== PROG.version || d[10] !== PROG.kindPortfolio) return { ok: false, why: "header" };
  if (Number(u(d, PV.off.layout_discriminator, 2)) !== PROG.discriminator) return { ok: false, why: "discriminator" };
  const bool = (b: number): boolean => { if (b > 1) throw new Error("bool"); return b === 1; };
  try {
    const legs: RefLeg[] = [];
    for (let s = 0; s < PROG.legCount; s++) {
      const b = PROG.legsOff + s * PROG.legStride, o = LG.off;
      const side = d[b + o.side];
      if (side > 1) throw new Error("side");
      legs.push({
        slot: s, active: bool(d[b + o.active]), assetIndex: Number(u(d, b + o.asset_index, 4)), marketId: u(d, b + o.market_id, 8), side,
        basisPosQ: i128(d, b + o.basis_pos_q), aBasis: u(d, b + o.a_basis, 16), kSnap: i128(d, b + o.k_snap), fSnap: i128(d, b + o.f_snap),
        kfEpochSnap: u(d, b + o.kf_epoch_snap, 8), epochSnap: u(d, b + o.epoch_snap, 8), lossWeight: u(d, b + o.loss_weight, 16),
        bSnap: u(d, b + o.b_snap, 16), bRem: u(d, b + o.b_rem, 16), bEpochSnap: u(d, b + o.b_epoch_snap, 8), bStale: bool(d[b + o.b_stale]),
        stale: bool(d[b + o.stale]), bandEpochSnap: u(d, b + o.band_epoch_snap, 8), bandLiqPending: bool(d[b + o.band_liq_pending]),
        rentSnap: u(d, b + o.rent_snap, 16), rentCarry: u(d, b + o.rent_carry, 8),
      });
    }
    return {
      ok: true,
      v: {
        version: PROG.version, accountLen: PROG.accountLen, legStride: PROG.legStride,
        marketGroupId: key(d, PV.off.market_group_id), portfolioAccountId: key(d, PV.off.portfolio_account_id), provenanceOwner: key(d, PV.off.owner),
        owner: key(d, BH.off.owner), capital: u(d, BH.off.capital, 16), pnl: i128(d, BH.off.pnl), reservedPnl: u(d, BH.off.reserved_pnl, 16),
        feeCredits: i128(d, BH.off.fee_credits), cancelDepositEscrow: u(d, BH.off.cancel_deposit_escrow, 16), lastFeeSlot: u(d, BH.off.last_fee_slot, 8),
        activeBitmap: u(d, BH.off.active_bitmap, 8), legs,
      },
    };
  } catch (e) {
    return { ok: false, why: (e as Error).message };
  }
}

const tryIdx = (d: Uint8Array): Outcome<DecodedPortfolio | null> => { try { return { ok: true, v: decodePortfolio(d) }; } catch (e) { return { ok: false, why: (e as { code?: string }).code ?? String(e) }; } };
const trySdk = (d: Uint8Array): Outcome<PortfolioV17> => { try { return { ok: true, v: parsePortfolioV17(d) }; } catch (e) { return { ok: false, why: (e as { code?: string }).code ?? String(e) }; } };

export interface Mismatch { input: string; field: string; idx: string; sdk: string; prog: string; matchesProg: "indexer" | "sdk" | "both" | "neither" | "n/a" }
const show = (v: unknown): string => (v === undefined ? "-" : typeof v === "bigint" ? `${v}n` : JSON.stringify(v));
const sideName = (s: number): string => (s === 0 ? "long" : "short");

/**
 * Compare every field the indexer exposes (version, accountLen, legStride, owner, marketGroupId, capital, pnl, positions
 * = active legs with assetIndex/marketId/side/basisPosQ/bandLiqPending/rentSnap) across idx/SDK/prog, plus every SDK leg
 * and header field against prog. `withProg` false = not an rc23 v2.2 account (the v2.1 fixture): idx vs SDK only.
 */
export function diffOne(input: string, d: Uint8Array, withProg = true): { mismatches: Mismatch[]; accepted: boolean } {
  const out: Mismatch[] = [];
  const I = tryIdx(d), S = trySdk(d), P: Outcome<RefPortfolio> = withProg ? progDecode(d) : { ok: false, why: "n/a" };
  let progOn = withProg;
  const add = (field: string, iv: unknown, sv: unknown, pv: unknown): void => {
    const [a, b, c] = [show(iv), show(sv), show(pv)];
    if (!progOn) { if (a !== b) out.push({ input, field, idx: a, sdk: b, prog: "n/a", matchesProg: "n/a" }); return; }
    if (a === b && b === c) return;
    const im = a === c, sm = b === c;
    out.push({ input, field, idx: a, sdk: b, prog: c, matchesProg: im && sm ? "both" : im ? "indexer" : sm ? "sdk" : "neither" });
  };
  // Accept/refuse parity. Indexer `null` ("not a wrapper portfolio", e.g. kind byte = market) yields no positions,
  // the same outcome as a refusal, so it counts as "refuse".
  const acc = (o: Outcome<unknown>): string => (o.ok && o.v !== null ? "accept" : "refuse");
  add("accept", acc(I), acc(S), withProg ? acc(P) : undefined);
  if (!(I.ok && I.v && S.ok)) return { mismatches: out, accepted: false };
  progOn = P.ok; // the program refused (row above): the remaining fields are compared indexer vs SDK only
  const iv = I.v, sv = S.v, pv = P.ok ? P.v : undefined;
  add("owner", iv.owner, sv.owner.toBase58(), pv?.owner);
  add("marketGroupId", iv.marketGroupId, sv.marketGroupId.toBase58(), pv?.marketGroupId);
  add("capital", iv.capital, sv.capital, pv?.capital);
  add("pnl", iv.pnl, sv.pnl, pv?.pnl);
  add("version", iv.version, resolvePortfolioLayout(d, { parser: "sdk-diff" }).version, pv?.version);
  add("accountLen", iv.accountLen, d.length, pv?.accountLen);
  add("legStride", iv.legStride, iv.legStride, pv?.legStride);
  if (withProg && pv) {
    // SDK-only fields vs the program (the indexer surfaces these through `raw`, which IS the SDK object).
    add("raw.portfolioAccountId", sv.portfolioAccountId.toBase58(), sv.portfolioAccountId.toBase58(), pv.portfolioAccountId);
    add("raw.provenanceOwner", sv.provenanceOwner.toBase58(), sv.provenanceOwner.toBase58(), pv.provenanceOwner);
    add("raw.reservedPnl", sv.reservedPnl, sv.reservedPnl, pv.reservedPnl);
    for (const [f, k] of [["residual_crystallized_loss_atoms_total", "residualCrystallizedLossAtomsTotal"], ["residual_spent_principal_atoms_total", "residualSpentPrincipalAtomsTotal"], ["residual_received_atoms_total", "residualReceivedAtomsTotal"], ["funding_long_paid_atoms_total", "fundingLongPaidAtomsTotal"], ["funding_long_received_atoms_total", "fundingLongReceivedAtomsTotal"], ["funding_short_paid_atoms_total", "fundingShortPaidAtomsTotal"], ["funding_short_received_atoms_total", "fundingShortReceivedAtomsTotal"]] as const) {
      add(`raw.${k}`, sv[k], sv[k], u(d, BH.off[f], 16));
    }
    add("raw.feeCredits", sv.feeCredits, sv.feeCredits, pv.feeCredits);
    add("raw.cancelDepositEscrow", sv.cancelDepositEscrow, sv.cancelDepositEscrow, pv.cancelDepositEscrow);
    add("raw.lastFeeSlot", sv.lastFeeSlot, sv.lastFeeSlot, pv.lastFeeSlot);
    add("raw.activeBitmap", sv.activeBitmap, sv.activeBitmap, pv.activeBitmap);
    add("raw.legs.length", sv.legs.length, sv.legs.length, pv.legs.length);
  }
  // Positions: the indexer's active-leg list vs the SDK's legs filtered the same way vs the program's active legs.
  const sActive = sv.legs.map((l, slot) => ({ l, slot })).filter((x) => x.l.active);
  const pActive = pv ? pv.legs.filter((l) => l.active) : undefined;
  add("positions.length", iv.positions.length, sActive.length, pActive?.length);
  const sSlots = sActive.map((x) => x.slot); // the indexer keeps leg order but not the slot number: SDK vs prog only
  add("positions.slots", sSlots, sSlots, pActive?.map((l) => l.slot));
  const n = Math.max(iv.positions.length, sActive.length, pActive?.length ?? 0);
  for (let k = 0; k < n; k++) {
    const ip = iv.positions[k], sl = sActive[k]?.l, pl = pActive?.[k];
    const f = `positions[${k}]`;
    add(`${f}.assetIndex`, ip?.assetIndex, sl?.assetIndex, pl?.assetIndex);
    add(`${f}.marketId`, ip?.marketId, sl?.marketId, pl?.marketId);
    add(`${f}.side`, ip?.side, sl === undefined ? undefined : sideName(sl.side), pl === undefined ? undefined : sideName(pl.side));
    add(`${f}.basisPosQ`, ip?.basisPosQ, sl?.basisPosQ, pl?.basisPosQ);
    add(`${f}.bandLiqPending`, ip?.bandLiqPending, sl?.bandLiqPending, pl?.bandLiqPending);
    add(`${f}.rentSnap`, ip?.rentSnap, sl?.rentSnap, pl?.rentSnap);
  }
  if (withProg && pv) {
    // Every SDK leg field (all 16 slots, active or not) vs the program.
    const legFields = ["active", "assetIndex", "marketId", "side", "basisPosQ", "aBasis", "kSnap", "fSnap", "kfEpochSnap", "epochSnap", "lossWeight", "bSnap", "bRem", "bEpochSnap", "bStale", "stale", "bandEpochSnap", "bandLiqPending", "rentSnap", "rentCarry"] as const;
    for (let s = 0; s < PROG.legCount; s++) {
      for (const fl of legFields) {
        const sval = (sv.legs[s] as unknown as Record<string, unknown>)?.[fl];
        add(`raw.legs[${s}].${fl}`, sval, sval, pv.legs[s][fl]);
      }
    }
  }
  return { mismatches: out, accepted: true };
}

// ---------------------------------------------------------------------------------------------------------------
// Inputs
// ---------------------------------------------------------------------------------------------------------------
interface Dump { source: string; rpc: string; commitment: string; slot: number; count: number; accounts: Array<{ pubkey: string; dataBase64: string }> }
const DEVNET: Dump = JSON.parse(gunzipSync(readFileSync(new URL("../fixtures/portfolio-v22/devnet-5ngg-portfolios.json.gz", import.meta.url))).toString("utf8"));
const devnet = DEVNET.accounts.map((a) => ({ name: `devnet:${a.pubkey}`, data: new Uint8Array(Buffer.from(a.dataBase64, "base64")) }));

const fixedKey = (n: number): PublicKey => new PublicKey(Uint8Array.from({ length: 32 }, (_, i) => (n * 37 + i) & 0xff));
const synthetic: Array<{ name: string; data: Uint8Array }> = [ // the tests/layout/portfolio.test.ts buildPortfolio cases
  { name: "synth:empty", data: buildPortfolio(LAYOUT_V22, [], fixedKey(1)) },
  { name: "synth:slot0+slot15", data: buildPortfolio(LAYOUT_V22, [{ index: 0, assetIndex: 0, marketId: 7n, side: 0, basisPosQ: 1_000n }, { index: 15, assetIndex: 5, marketId: 4242n, side: 1, basisPosQ: -2_500n }], fixedKey(1)) },
  { name: "synth:slot15", data: buildPortfolio(LAYOUT_V22, [{ index: 15, assetIndex: 5, marketId: 4242n, side: 1, basisPosQ: -2_500n }], fixedKey(1)) },
  { name: "synth:slot2", data: buildPortfolio(LAYOUT_V22, [{ index: 2, assetIndex: 1, marketId: 9n, side: 0, basisPosQ: 5n }], fixedKey(1)) },
];

// Mutations: written through the PROG offsets (never the SDK table).
const legOff = (slot: number, f: string): number => PROG.legsOff + slot * PROG.legStride + LG.off[f];
const U64_MAX = (1n << 64n) - 1n, U128_MAX = (1n << 128n) - 1n, I128_MAX = (1n << 127n) - 1n, I128_MIN = -(1n << 127n), U32_MAX = 0xffff_ffffn;
const setLeg = (d: Uint8Array, slot: number, v: { assetIndex?: bigint; marketId?: bigint; side?: number; basis?: bigint; band?: number; rent?: bigint; active?: number }): void => {
  d[legOff(slot, "active")] = v.active ?? 1;
  wr(d, BH.off.active_bitmap, 8, u(d, BH.off.active_bitmap, 8) | (1n << BigInt(slot))); // set this slot's bitmap bit (other mutations may still leave bitmap/flags out of step)
  if (v.assetIndex !== undefined) wr(d, legOff(slot, "asset_index"), 4, v.assetIndex);
  if (v.marketId !== undefined) wr(d, legOff(slot, "market_id"), 8, v.marketId);
  if (v.side !== undefined) d[legOff(slot, "side")] = v.side;
  if (v.basis !== undefined) wr(d, legOff(slot, "basis_pos_q"), 16, v.basis);
  if (v.band !== undefined) d[legOff(slot, "band_liq_pending")] = v.band;
  if (v.rent !== undefined) wr(d, legOff(slot, "rent_snap"), 16, v.rent);
};
type Mut = { name: string; f: (d: Uint8Array) => Uint8Array };
const inPlace = (name: string, g: (d: Uint8Array) => void): Mut => ({ name, f: (d) => { const c = new Uint8Array(d); g(c); return c; } });
const SLOTS = [0, 7, 15];
const MUTATIONS: Mut[] = [
  inPlace("zero-legs", (d) => { d.fill(0, PROG.legsOff, PROG.legsOff + PROG.legCount * PROG.legStride); wr(d, BH.off.active_bitmap, 8, 0n); }),
  inPlace("max-legs", (d) => { for (let s = 0; s < 16; s++) setLeg(d, s, { assetIndex: BigInt(s), marketId: BigInt(1000 + s), side: s & 1, basis: s & 1 ? -BigInt(s + 1) * 10n ** 12n : BigInt(s + 1) * 10n ** 12n }); wr(d, BH.off.active_bitmap, 8, 0xffffn); }),
  inPlace("max-legs+u64max", (d) => { for (let s = 0; s < 16; s++) setLeg(d, s, { assetIndex: U32_MAX - BigInt(s), marketId: U64_MAX - BigInt(s), side: 1, basis: I128_MIN + 1n, rent: U128_MAX, band: 1 }); }),
  ...SLOTS.flatMap((s) => [
    inPlace(`slot${s}:basis=-1`, (d) => setLeg(d, s, { assetIndex: 3n, marketId: 77n, side: 1, basis: -1n })),
    inPlace(`slot${s}:basis=i128min+1`, (d) => setLeg(d, s, { assetIndex: 3n, marketId: 77n, side: 1, basis: I128_MIN + 1n })),
    inPlace(`slot${s}:basis=i128min`, (d) => setLeg(d, s, { assetIndex: 3n, marketId: 77n, side: 1, basis: I128_MIN })),
    inPlace(`slot${s}:basis=i128max`, (d) => setLeg(d, s, { assetIndex: 3n, marketId: 77n, side: 0, basis: I128_MAX })),
    inPlace(`slot${s}:basis=0`, (d) => setLeg(d, s, { assetIndex: 3n, marketId: 77n, side: 0, basis: 0n })),
    inPlace(`slot${s}:marketId=u64max`, (d) => setLeg(d, s, { assetIndex: 3n, marketId: U64_MAX, side: 0, basis: 5n })),
    inPlace(`slot${s}:marketId=2^63`, (d) => setLeg(d, s, { assetIndex: 3n, marketId: 1n << 63n, side: 0, basis: 5n })),
    inPlace(`slot${s}:assetIndex=u32max`, (d) => setLeg(d, s, { assetIndex: U32_MAX, marketId: 1n, side: 0, basis: 5n })),
    inPlace(`slot${s}:rentSnap=u128max+band`, (d) => setLeg(d, s, { assetIndex: 3n, marketId: 77n, side: 0, basis: 5n, rent: U128_MAX, band: 1 })),
    inPlace(`slot${s}:allLegBytes=ff,active=1,side=1,bools=1`, (d) => {
      const b = PROG.legsOff + s * PROG.legStride; d.fill(0xff, b, b + PROG.legStride);
      for (const f of ["active", "side", "b_stale", "stale", "band_liq_pending"]) d[legOff(s, f)] = 1;
    }),
  ]),
  inPlace("capital=u128max,pnl=i128min", (d) => { wr(d, BH.off.capital, 16, U128_MAX); wr(d, BH.off.pnl, 16, I128_MIN); }),
  inPlace("capital=0,pnl=i128max", (d) => { wr(d, BH.off.capital, 16, 0n); wr(d, BH.off.pnl, 16, I128_MAX); }),
  inPlace("pnl=-1", (d) => wr(d, BH.off.pnl, 16, -1n)),
  inPlace("lastFeeSlot,bitmap=u64max", (d) => { wr(d, BH.off.last_fee_slot, 8, U64_MAX); wr(d, BH.off.active_bitmap, 8, U64_MAX); }),
  inPlace("owner!=provenanceOwner", (d) => { d.set(fixedKey(9).toBytes(), BH.off.owner); }),
  // Refusal parity (header/length): the program rejects all of these.
  { name: "len-1", f: (d) => d.slice(0, d.length - 1) },
  { name: "len+1", f: (d) => { const c = new Uint8Array(d.length + 1); c.set(d); return c; } },
  inPlace("discriminator=19", (d) => wr(d, PV.off.layout_discriminator, 2, 19n)),
  inPlace("version=18", (d) => wr(d, 8, 2, 18n)),
  inPlace("kind=market", (d) => { d[10] = 1; }),
  // Bytes the program's decode_bool/decode_side reject (v16.rs:34989-35009). Only the program writes these accounts
  // (it encodes 0/1 only), so they are not reachable on chain; kept to pin how the off-chain readers behave.
  ...SLOTS.flatMap((s) => [
    inPlace(`slot${s}:side=2`, (d) => setLeg(d, s, { assetIndex: 3n, marketId: 77n, side: 2, basis: 5n })),
    inPlace(`slot${s}:active=2`, (d) => setLeg(d, s, { active: 2, assetIndex: 3n, marketId: 77n, side: 0, basis: 5n })),
    inPlace(`slot${s}:bandLiqPending=2`, (d) => setLeg(d, s, { assetIndex: 3n, marketId: 77n, side: 0, basis: 5n, band: 2 })),
  ]),
];
const REFUSE = show("refuse"), ACCEPT = show("accept");
const LENIENT = /:(side|active|bandLiqPending)=2$/;

// Mutation bases: every real devnet account that has an active leg, plus one empty real account and two synthetics.
const realWithLegs = devnet.filter((x) => parsePortfolioV17(x.data).legs.some((l) => l.active));
const realEmpty = devnet.find((x) => !parsePortfolioV17(x.data).legs.some((l) => l.active))!;
const BASES = [...realWithLegs, realEmpty, synthetic[0], synthetic[1]];

const fmt = (m: Mismatch): string => `${m.input} | ${m.field} | idx=${m.idx} | sdk=${m.sdk} | prog=${m.prog} | matches prog: ${m.matchesProg}`;

describe("portfolio decode: indexer vs SDK vs program struct (rc23)", () => {
  it("the program-struct reader reproduces the program's own size asserts (217 B leg, 10,463 B body, legs at 356)", () => {
    expect(PROG.legStride).toBe(217);
    expect(BH.len).toBe(340);
    expect(PROG.legsOff).toBe(356);
    // v16.rs:33768 asserts size_of::<PortfolioAccountV16Account>() == 10463: legs + 32 x 196 B source domains + tail.
    const SOURCE_DOMAIN: readonly F[] = [["domain", 4], ["market_id", 8], ...Array.from({ length: 7 }, (_, i) => [`a${i}`, 16] as F), ["fee_last_slot", 8], ...Array.from({ length: 4 }, (_, i) => [`b${i}`, 16] as F)]; // v16.rs:33643-33662
    expect(offsets(SOURCE_DOMAIN).len).toBe(196);
    expect(BH.len + 16 * 217 + 32 * 196).toBeLessThan(10_463);
    // v16_program.rs:806-866: engine body (HEADER_LEN + 10,463) + matcher config 104 + portfolio id/sequence/expiry 3 x 8.
    expect(HEADER_LEN + 10_463 + 104 + 3 * 8).toBe(PROG.accountLen);
  });

  it(`(a) committed fixtures: v2.1 capture (idx vs SDK) + ${synthetic.length} v2.2 buildPortfolio cases (3-way): 0 mismatches`, () => {
    const all: Mismatch[] = [];
    const r21 = diffOne("fixture:sdk/portfolio-v18-active-leg.json", REAL_PORTFOLIO_V21, false);
    expect(r21.accepted).toBe(true);
    all.push(...r21.mismatches);
    for (const s of synthetic) { const r = diffOne(s.name, s.data); expect(r.accepted).toBe(true); all.push(...r.mismatches); }
    expect(all.map(fmt)).toEqual([]);
  });

  it(`(b) ${DEVNET.count} real devnet v2.2 portfolios (slot ${DEVNET.slot}): every account decodes, 0 mismatches`, () => {
    expect(DEVNET.count).toBeGreaterThanOrEqual(30);
    expect(devnet).toHaveLength(DEVNET.count);
    expect(DEVNET.slot).toBe(532_236_838);
    const all: Mismatch[] = [];
    let legs = 0;
    for (const x of devnet) {
      const r = diffOne(x.name, x.data);
      expect(r.accepted, x.name).toBe(true);
      all.push(...r.mismatches);
      legs += decodePortfolio(x.data)!.positions.length;
    }
    expect(all.map(fmt)).toEqual([]);
    expect(realWithLegs.length).toBe(27); // accounts with an open position at the dump slot
    expect(legs).toBe(27);
  });

  it(`(c) seeded boundary mutations x ${BASES.length} bases: indexer == SDK on every shared field; deviations from the structural program reader are only the pinned ones`, () => {
    const idxVsSdk: Mismatch[] = [];
    const vsProg = new Map<string, Set<string>>(); // mutation -> distinct "field: idx/sdk vs prog" rows
    let cases = 0, accepted = 0;
    for (const base of BASES) {
      for (const m of MUTATIONS) {
        const r = diffOne(`${base.name} ~ ${m.name}`, m.f(base.data));
        cases++;
        if (r.accepted) accepted++;
        for (const mm of r.mismatches) {
          if (mm.idx !== mm.sdk && !mm.field.startsWith("raw.")) idxVsSdk.push(mm);
          else {
            const set = vsProg.get(m.name) ?? new Set<string>();
            set.add(`${mm.field.replace(/\[\d+\]/g, "[i]")}: idx=${mm.idx} sdk=${mm.sdk} prog=${mm.prog}`);
            vsProg.set(m.name, set);
          }
        }
      }
    }
    expect([MUTATIONS.length, BASES.length, cases]).toEqual([52, 30, 1_560]);
    // 1) The indexer and the SDK agree on every shared field of every mutated input, accepted or not, except where the
    //    indexer refuses a length the program refuses too (the SDK parser alone is lenient on length).
    expect(idxVsSdk.filter((m) => !(m.field === "accept" && m.idx === REFUSE && m.prog === REFUSE)).map(fmt)).toEqual([]);
    const lenRows = idxVsSdk.filter((m) => m.field === "accept");
    expect(new Set(lenRows.map((m) => m.input.split(" ~ ").pop()))).toEqual(new Set(["len-1", "len+1"]));
    expect(lenRows.every((m) => m.idx === REFUSE && m.sdk === ACCEPT && m.prog === REFUSE && m.matchesProg === "indexer")).toBe(true);
    // 2) Divergences from the structural program reader are exactly: the length rows above, and bytes the program's decode_bool /
    //    decode_side would reject (unreachable: only the program writes these accounts). Both off-chain readers
    //    accept those and agree with each other.
    const unexpected = [...vsProg.keys()].filter((k) => !LENIENT.test(k));
    expect(unexpected).toEqual([]);
    for (const [k, rows] of vsProg) {
      if (!LENIENT.test(k)) continue;
      expect([...rows], k).toEqual(["accept: idx=\"accept\" sdk=\"accept\" prog=\"refuse\""]);
    }
    expect(accepted).toBe(1_410); // 1,560 - 30 bases x 5 header/length refusals
  });

  it("NEGATIVE CONTROL: a reader 1 byte off on basis_pos_q, or on the v2.1 leg stride, is flagged against the program", () => {
    const base = realWithLegs[0].data;
    const saved = LG.off.basis_pos_q;
    LG.off.basis_pos_q = saved + 1; // the program reader now disagrees with both readers under test
    try {
      const r = diffOne("neg:basis+1", base);
      const rows = r.mismatches.filter((m) => /^positions\[\d+\]\.basisPosQ$/.test(m.field));
      expect(rows.length).toBeGreaterThan(0);
      expect(rows.every((m) => m.idx === m.sdk && m.matchesProg === "neither")).toBe(true);
    } finally {
      LG.off.basis_pos_q = saved;
    }
    PROG.legStride = 152;
    try {
      expect(diffOne("neg:stride152", base).mismatches.length).toBeGreaterThan(0);
    } finally {
      PROG.legStride = 217;
    }
    expect(diffOne("neg:restored", base).mismatches).toEqual([]);
  });
});
