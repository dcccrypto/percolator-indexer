/**
 * Differential: the wrapper's v2.2 event spec at prog head (feat/v22-rc23-2026-10-22 7e9c1b65, docs/v22-fill-events.md and
 * src/fill_events_v22.rs) against the indexer's real decoder (src/parsers/v22FillEvents.ts).
 *
 * The older fixture (v22-fill-events-doc-examples.json) is from c6ee0b6e. Since then the program added REDUCE reasons 6-9, MOVE
 * sub 5 and emitting tags 19 / 30 / 39 / 64 / 124 (op 5) / 130. The worked examples themselves did not change. The head events
 * in the new fixture were encoded by the program's own `encode_reduce` / `encode_move` (see the fixture's `head_events_source`).
 *
 * Proven gap at 7e9c1b65 (tag 130 CloseRecoveryLegAtMark, REDUCE reason 9): `REDUCE_REASONS` has no 9 and
 * `EVENT_EMITTING_TAGS` has no 130 (src/parsers/v22FillEvents.ts:52 and :114). The indexer does not lose it silently (it
 * writes an `events_unknown` marker), but it records no reduce row. The cases that state the spec for it are `it.fails`
 * (they fail on this source and are expected to). When the decoder learns reason 9 / tag 130 they pass, vitest reports
 * them as failures, and the fix must drop them from `KNOWN_GAPS` (the "what the indexer does today" block then stops running).
 */
import { readFileSync } from "node:fs";
import { beforeEach, describe, expect, it } from "vitest";
import { PublicKey } from "@solana/web3.js";
import { LAYOUT_V22 } from "@percolatorct/sdk";
import {
  decodeFillEventToken, decodeV22LogEvents, EVENT_EMITTING_TAGS, FILL_EVENT_KIND, FILL_EVENT_VERSION, FILL_FLAG, LEV_GUARD_OP_LP_STOP, MOVE_LEN, MOVE_SUBS,
  REDUCE_REASONS, resetLogEventStats, type EventGate,
} from "../../src/parsers/v22FillEvents.js";
import type { RawInstruction } from "../../src/parsers/v22Events.js";

type Ex = { b64: string; bytes: number };
type HeadEvent = Ex & {
  ix_tag: number; reason?: number; sub?: number; portfolio?: number; counterparty?: number | null; asset_index: number | null;
  asset_gen?: string; signed_reduced_q?: string; price_e6?: string; a?: string; b?: string; c?: string;
};
type Fixture = {
  examples: Record<string, Ex>;
  head_codes: {
    kinds: Record<string, string>;
    version: number;
    fill_flags: Record<string, string>;
    reduce_reasons: Record<string, { name: string; units: string; tags: number[] }>;
    move_subs: Record<string, { name: string; tags: number[] }>;
    emitting_tags: number[];
  };
  head_events: Record<string, HeadEvent>;
};
const load = <T>(f: string): T => JSON.parse(readFileSync(new URL(`../fixtures/${f}`, import.meta.url), "utf8")) as T;
const HEAD = load<Fixture>("v22-fill-events-doc-examples-7e9c1b65.json");
const OLD = load<{ examples: Record<string, Ex> }>("v22-fill-events-doc-examples.json");

/** Spec values the indexer does not handle at d55fbca. Each is asserted to the spec and expected to fail. */
const KNOWN_GAPS = { reasons: new Set([9]), tags: new Set([130]) };

const key = (n: number): string => new PublicKey(new Uint8Array(32).fill(n)).toBase58();
const M = key(1);
const W = key(0xaa); // the pinned wrapper program id (fixed key: no ed25519 keygen)
const wrappers = new Set([W]);
const gate: EventGate = { isKnownMarket: (s) => s === M, versionOf: () => LAYOUT_V22.version, generationOf: () => 7n };
/** The instruction that emits the event: tag, and for the multi-op lev guard the op byte. */
const ix = (tag: number): RawInstruction => ({
  programId: W, accounts: [M], data: new Uint8Array(tag === 124 ? [tag, LEV_GUARD_OP_LP_STOP] : [tag]), ixIndex: 0, innerIndex: -1,
});
const run = (tag: number, ...b64: string[]) =>
  decodeV22LogEvents(
    { err: null, logMessages: [`Program ${W} invoke [1]`, ...b64.map((t) => `Program data: ${t}`), `Program ${W} success`] },
    [ix(tag)], wrappers, gate, { signature: "S" },
  );
const gapIt = (gap: boolean) => (gap ? it.fails : it);

beforeEach(() => resetLogEventStats());

describe("worked examples at 7e9c1b65", () => {
  it("are the c6ee0b6e examples byte for byte (the doc's examples section did not change)", () => {
    expect(Object.keys(HEAD.examples).sort()).toEqual(Object.keys(OLD.examples).sort());
    for (const [k, v] of Object.entries(HEAD.examples)) expect(v.b64, k).toBe(OLD.examples[k].b64);
  });

  it("decode to the values the doc states", () => {
    for (const [k, v] of Object.entries(HEAD.examples)) expect(Buffer.from(v.b64, "base64").length, k).toBe(v.bytes);
    const fill = decodeFillEventToken(HEAD.examples.fill_clipped_tradecpi.b64);
    expect(fill).toMatchObject({ ok: true, event: { kind: "fill", ixTag: 10, market: M, taker: key(2), lp: key(3) } });
    if (fill.ok && fill.event.kind === "fill")
      expect(fill.event.recs).toEqual([{ assetIndex: 0, assetGen: 7n, flags: 0x09, requestedQ: 15_000_000n, executedQ: 10_000_000n, priceE6: 100_000_000n, quotedPriceE6: 100_000_000n, feeAtoms: 1000n, backingFeeAtoms: 0n }]);
    const zero = decodeFillEventToken(HEAD.examples.fill_zero.b64);
    if (!zero.ok || zero.event.kind !== "fill") throw new Error("fill_zero did not decode");
    expect(zero.event.recs[0]).toMatchObject({ flags: 0x0d, requestedQ: 3_000_000n, executedQ: 0n, quotedPriceE6: 0n, feeAtoms: 0n });
    const batch = decodeFillEventToken(HEAD.examples.fill_batch_two_legs.b64);
    if (!batch.ok || batch.event.kind !== "fill") throw new Error("fill_batch_two_legs did not decode");
    expect(batch.event.ixTag).toBe(67);
    expect(batch.event.recs).toHaveLength(2);
    expect(batch.event.recs[1]).toMatchObject({ flags: 0x0a, priceE6: 250_000_000n, quotedPriceE6: 249_000_000n });
    expect(decodeFillEventToken(HEAD.examples.reduce_rebalance.b64)).toMatchObject({
      ok: true, event: { kind: "reduce", ixTag: 44, portfolio: key(2), counterparty: null, assetIndex: 0, assetGen: 7n, reason: 1, signedReducedQ: -4_000_000n, priceE6: 100_000_000n },
    });
    expect(decodeFillEventToken(HEAD.examples.move_earn_exit.b64)).toMatchObject({
      ok: true, event: { kind: "move", ixTag: 77, sub: 1, assetIndex: null, a: 9_000_000n, b: 1_250_000n, c: 10_000_000n },
    });
  });
});

describe("code tables at 7e9c1b65 vs the indexer", () => {
  it("kinds, version and FILL flags match", () => {
    expect(FILL_EVENT_VERSION).toBe(HEAD.head_codes.version);
    expect(Object.fromEntries(Object.entries(FILL_EVENT_KIND).map(([n, v]) => [String(v), n]))).toEqual(HEAD.head_codes.kinds);
    expect(Object.fromEntries(Object.entries(FILL_FLAG).map(([n, v]) => [String(v), n]))).toEqual(HEAD.head_codes.fill_flags);
  });

  it("every MOVE sub is known and every emitting tag of a sub is listed", () => {
    expect(Object.keys(MOVE_SUBS).sort()).toEqual(Object.keys(HEAD.head_codes.move_subs).sort());
    for (const [sub, s] of Object.entries(HEAD.head_codes.move_subs)) {
      expect(MOVE_SUBS[Number(sub)], sub).toBe(s.name.toLowerCase());
      for (const t of s.tags) expect(EVENT_EMITTING_TAGS.has(t), `sub ${sub} tag ${t}`).toBe(true);
    }
  });

  for (const [r, spec] of Object.entries(HEAD.head_codes.reduce_reasons)) {
    const n = Number(r);
    const gap = KNOWN_GAPS.reasons.has(n) || spec.tags.some((t) => KNOWN_GAPS.tags.has(t));
    gapIt(gap)(`REDUCE reason ${r} ${spec.name}: known, ${spec.units} units, tag ${spec.tags.join("/")} listed`, () => {
      expect(REDUCE_REASONS[n]).toEqual({ name: spec.name.toLowerCase(), units: spec.units });
      for (const t of spec.tags) expect(EVENT_EMITTING_TAGS.has(t), `tag ${t}`).toBe(true);
    });
  }

  it("the indexer knows no REDUCE reason or MOVE sub the program does not have", () => {
    for (const r of Object.keys(REDUCE_REASONS)) expect(HEAD.head_codes.reduce_reasons[r], `reason ${r}`).toBeDefined();
    for (const s of Object.keys(MOVE_SUBS)) expect(HEAD.head_codes.move_subs[s], `sub ${s}`).toBeDefined();
  });

  for (const t of HEAD.head_codes.emitting_tags) {
    gapIt(KNOWN_GAPS.tags.has(t))(`emitting tag ${t} is in EVENT_EMITTING_TAGS`, () => {
      expect(EVENT_EMITTING_TAGS.has(t)).toBe(true);
    });
  }
});

describe("head events (program encoder) through the real decoder", () => {
  for (const [name, e] of Object.entries(HEAD.head_events)) {
    const gap = (e.reason !== undefined && KNOWN_GAPS.reasons.has(e.reason)) || KNOWN_GAPS.tags.has(e.ix_tag);

    gapIt(gap)(`${name}: decodeFillEventToken gives the encoded fields`, () => {
      expect(Buffer.from(e.b64, "base64").length).toBe(e.bytes);
      const d = decodeFillEventToken(e.b64);
      if (e.reason !== undefined) {
        expect(d).toEqual({
          ok: true,
          event: {
            kind: "reduce", ixTag: e.ix_tag, market: M, portfolio: key(e.portfolio!), counterparty: e.counterparty == null ? null : key(e.counterparty),
            assetIndex: e.asset_index, assetGen: BigInt(e.asset_gen!), reason: e.reason, signedReducedQ: BigInt(e.signed_reduced_q!), priceE6: BigInt(e.price_e6!),
          },
        });
      } else {
        expect(e.bytes).toBe(MOVE_LEN);
        expect(d).toEqual({ ok: true, event: { kind: "move", ixTag: e.ix_tag, market: M, sub: e.sub, assetIndex: e.asset_index, a: BigInt(e.a!), b: BigInt(e.b!), c: BigInt(e.c!) } });
      }
    });

    gapIt(gap)(`${name}: decodeV22LogEvents under tag ${e.ix_tag} writes one attributed row`, () => {
      const res = run(e.ix_tag, e.b64);
      expect(res.status).toBe("ok");
      expect(res.rows).toHaveLength(1);
      const row = res.rows[0];
      if (e.reason !== undefined) {
        const spec = HEAD.head_codes.reduce_reasons[String(e.reason)];
        expect(row).toMatchObject({
          kind: "reduce_event", slab_address: M, asset_index: e.asset_index,
          // Owner-unsigned closes are attributed to the closed portfolio, the counterparty as subject (null when unilateral).
          actor: key(e.portfolio!), subject: e.counterparty == null ? null : key(e.counterparty),
          amount: BigInt(e.signed_reduced_q!).toString().replace("-", ""),
          detail: { ix_tag: e.ix_tag, reason: e.reason, reason_name: spec.name.toLowerCase(), units: spec.units, signed_reduced_q: e.signed_reduced_q, price_e6: e.price_e6, gen_current: true },
        });
      } else {
        expect(row).toMatchObject({ kind: "move_event", slab_address: M, asset_index: null, amount: null, detail: { ix_tag: e.ix_tag, sub: e.sub, sub_name: HEAD.head_codes.move_subs[String(e.sub)].name.toLowerCase(), resolved_slot: e.a } });
      }
    });
  }

  it("tag 64 writes both accounts' events, in account order, each naming the other", () => {
    const a = HEAD.head_events.reduce_force_close_abandoned_a;
    const b = HEAD.head_events.reduce_force_close_abandoned_b;
    const res = run(64, a.b64, b.b64);
    expect(res.status).toBe("ok");
    expect(res.rows.map((r) => [r.actor, r.subject, r.amount])).toEqual([[key(2), key(3), "4000000"], [key(3), key(2), "4000000"]]);
  });
});

describe.runIf(KNOWN_GAPS.tags.has(130))("what the indexer does today with the tag 130 / reason 9 gap (loud, not silent)", () => {
  const ev = HEAD.head_events.reduce_close_recovery_leg;

  it("decode skips reason 9 as unknown_reason", () => {
    expect(decodeFillEventToken(ev.b64)).toEqual({ ok: false, skip: "unknown_reason" });
  });

  it("a tx whose only wrapper instruction is tag 130: no reduce row, one events_unknown marker (unlisted_tag)", () => {
    const res = run(130, ev.b64);
    expect(res.status).toBe("unknown");
    if (res.status === "unknown") expect(res.reason).toBe("unlisted_tag");
    expect(res.rows.map((r) => [r.kind, r.slab_address])).toEqual([["events_unknown", M]]);
  });

  it("tag 130 beside a listed tag: the other events are kept, reason 9 becomes an unknown_code marker", () => {
    const tx = {
      err: null,
      logMessages: [
        `Program ${W} invoke [1]`, `Program data: ${HEAD.examples.reduce_rebalance.b64}`, `Program ${W} success`,
        `Program ${W} invoke [1]`, `Program data: ${ev.b64}`, `Program ${W} success`,
      ],
    };
    const res = decodeV22LogEvents(tx, [{ ...ix(44), ixIndex: 0 }, { ...ix(130), ixIndex: 1 }], wrappers, gate, { signature: "S" });
    expect(res.status).toBe("unknown");
    if (res.status === "unknown") expect(res.reason).toBe("unknown_code");
    expect(res.rows.map((r) => r.kind)).toEqual(["reduce_event", "events_unknown"]);
  });
});
