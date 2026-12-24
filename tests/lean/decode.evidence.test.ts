/**
 * The decoder's EVIDENCE RULES, proven by breaking the evidence of a real captured transaction one way at a time: a fill whose
 * ctx was rewritten, a fee that two instructions could have caused, a deposit that disagrees with the vault's token balance, ...
 * Each must be refused (`unresolved`), never turned into a guessed row. Also covers the bilateral Trade (op 11), for which the
 * e2e has no transaction: it is built from the real market/portfolio bytes of the capture.
 */
import { describe, expect, it } from "vitest";
import { bySig, decodeFixture, journey, manifest, programs, type FixtureTx } from "./fixture.js";
import { CORE_OP, CtxOff, MktOff } from "../../src/lean/layout.js";

const clone = <T>(x: T): T => JSON.parse(JSON.stringify(x));
const jr = (id: string) => journey.find((r) => r.id === id)!;
const tx = (id: string): FixtureTx => clone(bySig.get(jr(id).sig!)!);
const b64 = (u: Uint8Array) => Buffer.from(u).toString("base64");
const bytes = (s: string) => new Uint8Array(Buffer.from(s, "base64"));
const wr64 = (b: Uint8Array, off: number, v: bigint) => new DataView(b.buffer, b.byteOffset).setBigUint64(off, v, true);
const rd64 = (b: Uint8Array, off: number) => new DataView(b.buffer, b.byteOffset).getBigUint64(off, true);
const twmIx = (t: FixtureTx) => t.tx.transaction.message.instructions.find((i: any) => i.programId === manifest.programs.core && i.data && decodeB58(i.data)[0] === CORE_OP.TradeWithMatcher);
const ctxKey = (t: FixtureTx) => twmIx(t).accounts[5] as string;

describe("evidence rules (one broken piece of evidence at a time)", () => {
  const ID = "M1.lena.short-BTC.1";

  it("baseline: the untouched transaction decodes", () => {
    const d = decodeFixture(tx(ID));
    expect(d.trades).toHaveLength(1);
    expect(d.unresolved).toEqual([]);
  });

  it("ctx rewritten after this instruction (seq != the CPI request's seq): refused, no row", () => {
    const t = tx(ID);
    const post = bytes(t.accountStates[ctxKey(t)].post!.data);
    wr64(post, CtxOff.seq, rd64(post, CtxOff.seq) + 1n);
    t.accountStates[ctxKey(t)].post = { data: b64(post) };
    const d = decodeFixture(t);
    expect(d.trades).toEqual([]);
    expect(d.events.filter((e) => e.kind === "fill")).toEqual([]);
    expect(d.unresolved[0].reason).toContain("seq");
  });

  it("ctx PRE seq not request seq - 1: refused", () => {
    const t = tx(ID);
    const pre = bytes(t.accountStates[ctxKey(t)].pre!.data);
    wr64(pre, CtxOff.seq, rd64(pre, CtxOff.seq) + 7n);
    t.accountStates[ctxKey(t)].pre = { data: b64(pre) };
    expect(decodeFixture(t).trades).toEqual([]);
  });

  it("ctx POST state not available: refused (never read from a later state)", () => {
    const t = tx(ID);
    delete t.accountStates[ctxKey(t)];
    const d = decodeFixture(t);
    expect(d.trades).toEqual([]);
    expect(d.unresolved[0].reason).toContain("ctx POST state missing");
  });

  it("a quote the Core would have rejected (fill > maxQty) is not written", () => {
    const t = tx(ID);
    const post = bytes(t.accountStates[ctxKey(t)].post!.data);
    wr64(post, CtxOff.quotesBase + 8, 10_000_000n); // fillQty above the request's maxQty 6000
    t.accountStates[ctxKey(t)].post = { data: b64(post) };
    expect(decodeFixture(t).trades).toEqual([]);
  });

  it("matcher CPI request missing from the inner instructions: refused", () => {
    const t = tx(ID);
    t.tx.meta.innerInstructions = [];
    expect(decodeFixture(t).trades).toEqual([]);
  });

  it("two fee-affecting instructions name the market: fill written, fee NOT attributed (0 + unresolved)", () => {
    const t = tx(ID);
    const ix = twmIx(t);
    const claim = { programId: manifest.programs.core, accounts: [ix.accounts[0], ix.accounts[6], ix.accounts[2], ix.accounts[0], ix.accounts[0], ix.accounts[0], ix.accounts[0]], data: "" };
    t.tx.transaction.message.instructions.push({ ...claim, data: encodeB58(Uint8Array.from([CORE_OP.ClaimReward, 0, 0, 0, 0, 0, 0, 0, 0])) });
    const d = decodeFixture(t);
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0].fee).toBe(0);
    expect(d.trades[0].size).toBe("2985");
    expect(d.unresolved.some((u) => u.reason.includes("fee not attributed") && u.reason.includes("2 fee-affecting"))).toBe(true);
    expect(d.events.find((e) => e.kind === "fill")!.detail.fee_atoms).toBeNull();
  });

  it("market state missing: fill written with exact size/price, fee not attributed", () => {
    const t = tx(ID);
    delete t.accountStates[twmIx(t).accounts[6]];
    const d = decodeFixture(t);
    expect(d.trades[0].size).toBe("2985");
    expect(d.trades[0].fee).toBe(0);
    expect(d.unresolved).toHaveLength(1);
  });

  it("a failed transaction decodes to nothing", () => {
    const t = tx(ID);
    t.tx.meta.err = { InstructionError: [3, { Custom: 130 }] };
    const d = decodeFixture(t);
    expect([d.trades.length, d.events.length, d.unresolved.length]).toEqual([0, 0, 0]);
  });

  it("deposit amount that disagrees with the dex vault's token balance change: refused", () => {
    const t = tx("M1.lena.cap.open");
    const vault = t.tx.transaction.message.instructions.find((i: any) => i.programId === manifest.programs.core && i.data && decodeB58(i.data)[0] === CORE_OP.DepositCollateral)!.accounts[5];
    const idx = t.tx.transaction.message.accountKeys.findIndex((k: any) => k.pubkey === vault);
    const post = t.tx.meta.postTokenBalances.find((b: any) => b.accountIndex === idx);
    post.uiTokenAmount.amount = String(BigInt(post.uiTokenAmount.amount) + 1n);
    const d = decodeFixture(t);
    expect(d.events.filter((e) => e.kind === "collateral_deposit")).toEqual([]);
    expect(d.unresolved[0].reason).toContain("dex vault token balance change");
  });

  it("liquidation: partial close is read from the victim's leg diff, not the request", () => {
    const t = tx("M1.liq");
    const liq = t.tx.transaction.message.instructions.find((i: any) => i.programId === manifest.programs.core && i.data && decodeB58(i.data)[0] === CORE_OP.Liquidate)!;
    const victim = liq.accounts[2];
    const post = bytes(t.accountStates[victim].post!.data);
    // pretend the leg survived with 100 raw left: closed = 466666 - 100
    const base = 144; // slot 0 of the victim portfolio
    post[base + 0] = 1;
    post[base + 1] = 1;
    wr64(post, base + 48, 100n);
    new Uint8Array(post.buffer, post.byteOffset + base + 16, 32).set(new Uint8Array(Buffer.from(decodeB58(liq.accounts[1]))));
    t.accountStates[victim].post = { data: b64(post) };
    const d = decodeFixture(t);
    expect(d.trades[0].size).toBe("466566");
  });

  it("liquidation without the victim's PRE state is unresolved (no guessed size)", () => {
    const t = tx("M1.liq");
    const liq = t.tx.transaction.message.instructions.find((i: any) => i.programId === manifest.programs.core && i.data && decodeB58(i.data)[0] === CORE_OP.Liquidate)!;
    delete t.accountStates[liq.accounts[2]];
    const d = decodeFixture(t);
    expect(d.trades).toEqual([]);
    expect(d.unresolved[0].reason).toContain("victim");
  });

  it("an unknown core opcode is reported, not dropped silently", () => {
    const t = tx(ID);
    t.tx.transaction.message.instructions.push({ programId: manifest.programs.core, accounts: [], data: encodeB58(Uint8Array.from([99])) });
    expect(decodeFixture(t).unresolved.some((u) => u.op === "op99")).toBe(true);
  });
});

describe("bilateral Trade (op 11) built from the capture's real account bytes", () => {
  // ix: [11, mode, qty u64, execPrice u64]; accounts [dex, market, longPfl, longOwner, shortPfl, shortOwner]
  function build(mode: number, execPrice: bigint, withMarket = true) {
    const base = tx("M1.lena.short-BTC.0");
    const ix = twmIx(base);
    const [dex, , , , , , market] = ix.accounts as string[];
    const data = new Uint8Array(18);
    data[0] = 11;
    data[1] = mode;
    wr64(data, 2, 1500n);
    wr64(data, 10, execPrice);
    const t: FixtureTx = {
      signature: "SYNTH" + "1".repeat(80),
      slot: 5,
      blockTime: 1_797_000_000,
      accountStates: withMarket ? { [market]: clone(base.accountStates[market]) } : {},
      tx: {
        transaction: {
          message: {
            accountKeys: ["LongOwner1111111111111111111111111111111111", "ShortOwner111111111111111111111111111111111"].map((k, i) => ({ pubkey: k, signer: true, writable: i === 0 })),
            instructions: [{ programId: manifest.programs.core, accounts: [dex, market, "LP1", "LongOwner1111111111111111111111111111111111", "SP1", "ShortOwner111111111111111111111111111111111"], data: encodeB58(data) }],
          },
        },
        meta: { err: null, innerInstructions: [], logMessages: [], preTokenBalances: [], postTokenBalances: [] },
      },
    };
    // a fee of 150 atoms for this fill: rewardAccrued 1000 -> 1150
    if (withMarket) {
      const pre = bytes(t.accountStates[market].pre!.data);
      const post = bytes(t.accountStates[market].post!.data);
      wr64(pre, MktOff.rewardAccrued, 1000n);
      wr64(post, MktOff.rewardAccrued, 1150n);
      wr64(pre, MktOff.markPrice, 50_000_000_000n);
      t.accountStates[market] = { pre: { data: b64(pre) }, post: { data: b64(post) } };
    }
    return { t, market };
  }

  it("OPEN at an explicit price: one row for the long owner, buying", () => {
    const { t, market } = build(0, 49_900_000_000n);
    const d = decodeFixture(t);
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0]).toMatchObject({ slab_address: market, trader: "LongOwner1111111111111111111111111111111111", side: "long", size: "1500", price: 49_900, fee: 0.00015, is_liquidation: false, leg_index: 0, size_provenance: "legacy_unverified" });
  });
  it("CLOSE at mark (execPrice 0): the long owner sells, price = the market's mark", () => {
    const { t } = build(1, 0n);
    const d = decodeFixture(t);
    expect(d.trades[0]).toMatchObject({ side: "short", price: 50_000, size: "1500" });
  });
  it("execPrice 0 and no market state: refused", () => {
    const { t } = build(0, 0n, false);
    const d = decodeFixture(t);
    expect(d.trades).toEqual([]);
    expect(d.unresolved[0].reason).toContain("mark");
  });
  it("a hand-off bilateral mode (2) is decoded as the pflL owner's sale (modes 2/3/4: tests/lean/rcTrade.test.ts); a non-Core mode is refused", () => {
    const { t } = build(2, 49_900_000_000n);
    const d = decodeFixture(t);
    expect(d.trades).toHaveLength(1);
    expect(d.trades[0].side).toBe("short");
    const bad = decodeFixture(build(9, 49_900_000_000n).t);
    expect(bad.trades).toEqual([]);
    expect(bad.unresolved[0].reason).toContain("mode 9");
  });
});

// ---- tiny base58 helpers (the decoder has its own; the tests build instructions with these) ----
const ALPHA = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
function encodeB58(b: Uint8Array): string {
  let zeros = 0;
  while (zeros < b.length && b[zeros] === 0) zeros++;
  let n = 0n;
  for (const x of b) n = (n << 8n) | BigInt(x);
  let s = "";
  while (n > 0n) {
    s = ALPHA[Number(n % 58n)] + s;
    n /= 58n;
  }
  return "1".repeat(zeros) + s;
}
function decodeB58(s: string): number[] {
  let n = 0n;
  for (const c of s) n = n * 58n + BigInt(ALPHA.indexOf(c));
  const out: number[] = [];
  while (n > 0n) {
    out.unshift(Number(n & 0xffn));
    n >>= 8n;
  }
  const zeros = s.length - s.replace(/^1+/, "").length;
  return [...new Array(zeros).fill(0), ...out];
}
void programs;
