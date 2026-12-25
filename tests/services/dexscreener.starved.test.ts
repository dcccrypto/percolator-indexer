import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import fs from "node:fs";
import path from "node:path";

vi.mock("@percolatorct/shared", () => ({
  createLogger: () => ({ info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() }),
}));

import {
  resolveIdentitiesByCa,
  DEXSCREENER_PAIR_CAP,
  DEXSCREENER_MAX_EXTRA_REQUESTS,
} from "../../src/services/dexscreener.js";

const API = "https://api.dexscreener.com/latest/dex/tokens/";

/**
 * Real replies recorded 2026-12-23 for 30 mainnet mints (10 liquid + 20 fresh
 * profiles). The first reply is the 30-address batch: exactly 30 pairs, and 16 of
 * the 30 mints (USDT and WIF among them) are not a base token in it. Each of the
 * 30 resolves on its own single-address call.
 */
const REC = JSON.parse(
  fs.readFileSync(path.join(__dirname, "../fixtures/dexscreener-starved/replies-30.json"), "utf8"),
) as { mints: string[]; replies: { asked: string[]; pairs: unknown[] }[] };

const WIF = "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm";
const USDT = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB";

type Reply = { ok?: boolean; status?: number; pairs?: unknown[] | null; throws?: boolean };

/** fetch stub that answers by the requested address list. */
function stubFetch(answer: (cas: string[]) => Reply) {
  const fn = vi.fn(async (url: string) => {
    const cas = url.slice(API.length).split(",");
    const r = answer(cas);
    if (r.throws) throw new Error("network down");
    return { ok: r.ok ?? true, status: r.status ?? 200, json: async () => ({ pairs: r.pairs ?? null }) };
  });
  vi.stubGlobal("fetch", fn);
  return fn;
}

const asked = (fn: ReturnType<typeof stubFetch>) => fn.mock.calls.map((c) => String(c[0]).slice(API.length).split(","));

const pair = (address: string, symbol: string) => ({
  chainId: "solana",
  baseToken: { address, symbol, name: symbol },
  liquidity: { usd: 1000 },
});

/** A capped reply filled by one busy token, as SOL or USDC do. */
const BUSY = "So11111111111111111111111111111111111111112";
const capped = () => Array.from({ length: DEXSCREENER_PAIR_CAP }, () => pair(BUSY, "SOL"));

// Distinct valid base58 addresses (32 chars).
const addr = (i: number) => `${"1".repeat(28)}${"ABCDEFGH"[Math.floor(i / 8) % 8]}${"abcdefgh"[i % 8]}zz`;

describe("resolveIdentitiesByCa — addresses starved out of a capped reply", () => {
  beforeEach(() => vi.unstubAllGlobals());
  afterEach(() => vi.unstubAllGlobals());

  it("recorded 30-mint batch: the capped reply really lacks WIF and USDT", () => {
    const first = REC.replies[0];
    expect(first.asked).toEqual(REC.mints);
    expect(first.pairs).toHaveLength(30);
    const bases = new Set(first.pairs.map((p: any) => p.baseToken.address));
    expect(bases.has(WIF)).toBe(false);
    expect(bases.has(USDT)).toBe(false);
  });

  it("recorded replies: all 30 mints resolve, WIF and USDT included", async () => {
    const byList = new Map(REC.replies.map((r) => [r.asked.join(","), r.pairs]));
    const fn = stubFetch((cas) => {
      const pairs = byList.get(cas.join(","));
      if (!pairs) throw new Error(`unrecorded request for ${cas.length} addresses`);
      return { pairs };
    });

    const out = await resolveIdentitiesByCa(REC.mints);

    expect(out.size).toBe(30);
    expect(out.get(WIF)?.symbol).toBe("$WIF");
    expect(out.get(USDT)?.symbol).toBe("USDT");
    expect(fn).toHaveBeenCalledTimes(3);
    // The follow-up asks only for what the capped reply left unresolved.
    expect(asked(fn)[1]).toHaveLength(16);
    expect(asked(fn)[1]).toContain(WIF);
  });

  it("a reply under the cap is complete: no follow-up for unknown addresses", async () => {
    const a = addr(0);
    const fn = stubFetch(() => ({ pairs: [pair(BUSY, "SOL")] }));
    const out = await resolveIdentitiesByCa([BUSY, a]);
    expect(out.has(BUSY)).toBe(true);
    expect(out.has(a)).toBe(false);
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it("does not re-ask when a capped reply resolved everything", async () => {
    const fn = stubFetch(() => ({ pairs: capped() }));
    await resolveIdentitiesByCa([BUSY]);
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it("halves a group that resolved nothing instead of repeating it", async () => {
    const all = [addr(0), addr(1), addr(2), addr(3)];
    const fn = stubFetch((cas) => (cas.length > 1 ? { pairs: capped() } : { pairs: [pair(cas[0], `T${all.indexOf(cas[0])}`)] }));

    const out = await resolveIdentitiesByCa(all);

    expect(out.size).toBe(4);
    expect(asked(fn)).toEqual([all, all.slice(0, 2), all.slice(2), [all[0]], [all[1]], [all[2]], [all[3]]]);
  });

  it("never makes more than 1 + DEXSCREENER_MAX_EXTRA_REQUESTS requests", async () => {
    const all = Array.from({ length: 30 }, (_, i) => addr(i));
    const fn = stubFetch(() => ({ pairs: capped() }));

    const out = await resolveIdentitiesByCa(all);

    expect(out.size).toBe(0);
    expect(fn).toHaveBeenCalledTimes(1 + DEXSCREENER_MAX_EXTRA_REQUESTS);
  });

  it("a single address whose own reply is capped without it is not re-asked", async () => {
    const a = addr(5);
    const fn = stubFetch(() => ({ pairs: capped() }));
    expect((await resolveIdentitiesByCa([a])).size).toBe(0);
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it("a failing follow-up stops the pass, keeps earlier results and does not throw", async () => {
    const a = addr(1);
    const b = addr(2);
    const fn = stubFetch((cas) => (cas.length === 3 ? { pairs: capped() } : { throws: true }));
    const out = await resolveIdentitiesByCa([BUSY, a, b]);
    expect(out.has(BUSY)).toBe(true);
    expect(out.size).toBe(1);
    expect(fn).toHaveBeenCalledTimes(2);
  });

  it("a non-ok follow-up stops the pass", async () => {
    const all = [addr(0), addr(1), addr(2), addr(3)];
    const fn = stubFetch((cas) => (cas.length === 4 ? { pairs: capped() } : { ok: false, status: 429 }));
    const out = await resolveIdentitiesByCa(all);
    expect(out.size).toBe(0);
    expect(fn).toHaveBeenCalledTimes(2);
  });
});
