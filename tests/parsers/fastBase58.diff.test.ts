/**
 * Differential test: the indexer's fast base58 decoders against the bs58 packages already in node_modules.
 *   Under test: decodeBase58Fast from src/parsers/fastBase58.ts (its only export; decodes instruction data in
 *   percolatorTxParser.ts) and the separate decodeBase58Fast in src/parsers/matcherFill.ts (matcher-fill ix data).
 *   References: bs58@4.0.1, the copy @solana/web3.js resolves (PublicKey.toBase58 / new PublicKey(str) use it),
 *   and bs58@6.0.0, the copy @percolatorct/shared resolves. Neither is a direct dependency, so both are loaded
 *   with createRequire from the package that owns them.
 *
 * Inputs: all-zero buffers, leading-zero runs 1..32 (base58 "1" prefixes), every 32/64-byte value with one byte
 * set to 0x00/0x01/0xff over a 0x00 and a 0xff fill, seeded random 32- and 64-byte buffers, every real base58
 * string in the committed fixtures, invalid strings, and every UTF-16 code unit 0..0x2ff.
 * Checks: bs58@4.encode == bs58@6.encode; each fast decoder == the original bytes == bs58@6.decode == bs58@4.decode;
 * invalid input: bs58 throws, the fast decoders return null and never throw.
 *
 * Random count: one bs58 encode costs ~10-40 us per buffer on the loaded Mac mini, so the default run does 5k
 * random buffers (fast vs original bytes; the first 500 per length also against both bs58 decoders) to stay under
 * 2 s. FB58_FULL=1 runs the full 200k (same seed, same generator, a superset).
 */
import { createRequire } from "node:module";
import { readdirSync, readFileSync, realpathSync, statSync } from "node:fs";
import path from "node:path";
import { describe, expect, it, vi } from "vitest";

// fastBase58.ts imports @percolatorct/shared only for non-string input, matcherFill.ts only for a lazy logger; the
// barrel costs seconds to load. The decodeBase58 stub throws, so string input is proven never to delegate.
vi.mock("@percolatorct/shared", () => ({
  decodeBase58: () => {
    throw new Error("decodeBase58Fast delegated a string input to @percolatorct/shared");
  },
  createLogger: () => ({ info() {}, warn() {}, error() {}, debug() {} }),
}));

import { decodeBase58Fast } from "../../src/parsers/fastBase58.js";
import { decodeBase58Fast as matcherFillDecode } from "../../src/parsers/matcherFill.js";

type Decoder = (s: string) => Uint8Array | null;
const FAST: Array<[string, Decoder]> = [
  ["fastBase58", decodeBase58Fast],
  ["matcherFill", matcherFillDecode],
];

type Bs58 = { encode(b: Uint8Array): string; decode(s: string): Uint8Array; decodeUnsafe(s: string): Uint8Array | undefined };

const ROOT = path.resolve(__dirname, "../..");
const rootRequire = createRequire(path.join(ROOT, "package.json"));
const web3Require = createRequire(rootRequire.resolve("@solana/web3.js"));
const sharedRequire = createRequire(realpathSync(path.join(ROOT, "node_modules/@percolatorct/shared/package.json")));
const unwrap = (m: unknown): Bs58 => ((m as { default?: Bs58 }).default ?? (m as Bs58));
const BS58_4 = unwrap(web3Require("bs58"));
const BS58_6 = unwrap(sharedRequire("bs58"));

const FULL = process.env.FB58_FULL === "1";
const RANDOM_PER_LEN = FULL ? 100_000 : 2_500; // per length (32 and 64)
const RANDOM_FULL_XCHECK = 500; // per length: also bs58@4.encode and both bs58 decodes
const SEED = 0x5eed_b58;

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return (t ^ (t >>> 14)) >>> 0;
  };
}

function randomBuffers(len: number, count: number, seed: number): Uint8Array[] {
  const next = mulberry32(seed);
  const out: Uint8Array[] = [];
  for (let i = 0; i < count; i++) {
    const b = new Uint8Array(len);
    for (let j = 0; j < len; j += 4) {
      const r = next();
      b[j] = r & 0xff;
      b[j + 1] = (r >>> 8) & 0xff;
      b[j + 2] = (r >>> 16) & 0xff;
      b[j + 3] = r >>> 24;
    }
    out.push(b);
  }
  return out;
}

function edgeBuffers(): Uint8Array[] {
  const out: Uint8Array[] = [];
  for (let n = 0; n <= 64; n++) out.push(new Uint8Array(n)); // all-zero, every length 0..64
  const tail = mulberry32(SEED ^ 0x7a11);
  for (const len of [32, 64]) {
    for (let z = 1; z <= 32; z++) {
      for (const fill of ["ff", "01", "rand"] as const) {
        const b = new Uint8Array(len);
        for (let j = z; j < len; j++) b[j] = fill === "ff" ? 0xff : fill === "01" ? 0x01 : tail() & 0xff;
        out.push(b);
      }
    }
    for (const base of [0x00, 0xff]) {
      for (let i = 0; i < len; i++) {
        for (const v of [0x00, 0x01, 0xff]) {
          const b = new Uint8Array(len).fill(base);
          b[i] = v;
          out.push(b);
        }
      }
    }
  }
  return out;
}

const B58_RE = /^[1-9A-HJ-NP-Za-km-z]+$/;
/** Keys/signatures (>= 32 chars anywhere) and instruction data (any length under a `data` key). */
function realFixtureStrings(): string[] {
  const found = new Set<string>();
  const walk = (v: unknown, key?: string): void => {
    if (typeof v === "string") {
      if ((v.length >= 32 || key === "data") && B58_RE.test(v)) found.add(v);
    } else if (Array.isArray(v)) v.forEach((x) => walk(x, key));
    else if (v && typeof v === "object") for (const [k, x] of Object.entries(v)) (walk(k), walk(x, k));
  };
  const visit = (dir: string): void => {
    for (const name of readdirSync(dir).sort()) {
      const p = path.join(dir, name);
      if (statSync(p).isDirectory()) visit(p);
      else if (name.endsWith(".json")) {
        walk(JSON.parse(readFileSync(p, "utf8")));
        const stem = name.slice(0, -5);
        if (stem.length >= 32 && B58_RE.test(stem)) found.add(stem); // tests/fixtures/lp-vault/<signature>.json
      }
    }
  };
  visit(path.join(ROOT, "tests/fixtures"));
  visit(path.join(ROOT, "tests/parsers/fixtures"));
  return [...found].sort();
}

const hex = (b: Uint8Array | null | undefined): string => (b == null ? String(b) : Buffer.from(b).toString("hex"));

type Mismatch = { decoder: string; input: string; what: string; got: string; want: string };

/** Decode every string with each fast decoder first and keep all results until the end, so a decoder that hands
 * back a reused scratch buffer shows up as a mismatch. `want[i]` is the expected hex (or "null"). */
function fastVs(strs: string[], want: string[], what: string): Mismatch[] {
  const bad: Mismatch[] = [];
  for (const [name, dec] of FAST) {
    const got = strs.map((s) => dec(s));
    for (let i = 0; i < strs.length; i++) {
      const g = hex(got[i]);
      if (g !== want[i]) bad.push({ decoder: name, input: strs[i], what, got: g, want: want[i] });
      if (got[i] !== null && !(got[i] instanceof Uint8Array)) bad.push({ decoder: name, input: strs[i], what: "type", got: typeof got[i], want: "Uint8Array" });
    }
  }
  return bad;
}

/** Full cross-check: both bs58 encodes agree, and each fast decoder == original bytes == both bs58 decodes. */
function diffBuffersFull(bufs: Uint8Array[]): Mismatch[] {
  const strs = bufs.map((b) => BS58_6.encode(b));
  const want = bufs.map(hex);
  const bad = fastVs(strs, want, "vs original bytes");
  for (let i = 0; i < bufs.length; i++) {
    const s4 = BS58_4.encode(bufs[i]);
    if (s4 !== strs[i]) bad.push({ decoder: "bs58@4", input: want[i], what: "encode vs bs58@6.encode", got: s4, want: strs[i] });
  }
  bad.push(...fastVs(strs, strs.map((s) => hex(BS58_6.decode(s))), "vs bs58@6.decode"));
  bad.push(...fastVs(strs, strs.map((s) => hex(BS58_4.decode(s))), "vs bs58@4.decode"));
  return bad;
}

/** Light path for the bulk random sweep: one bs58@6 encode, each fast decoder vs the original bytes. */
function diffBuffersLight(bufs: Uint8Array[]): Mismatch[] {
  return fastVs(
    bufs.map((b) => BS58_6.encode(b)),
    bufs.map(hex),
    "vs original bytes",
  );
}

function diffStrings(strs: string[]): Mismatch[] {
  return [
    ...fastVs(strs, strs.map((s) => hex(BS58_6.decode(s))), "vs bs58@6.decode"),
    ...fastVs(strs, strs.map((s) => hex(BS58_4.decode(s))), "vs bs58@4.decode"),
  ];
}

type Outcome = string; // "ok:<hex>" | "null" | "undefined" | "throw"
function outcome(f: () => Uint8Array | null | undefined): Outcome {
  try {
    const r = f();
    return r == null ? String(r) : `ok:${hex(r)}`;
  } catch {
    return "throw";
  }
}

const VALID_KEY = "So11111111111111111111111111111111111111112";
const INVALID: Array<[string, string]> = [
  ["'0'", "0"],
  ["'O'", "O"],
  ["'I'", "I"],
  ["'l'", "l"],
  ["'é' (U+00E9)", "é"],
  ["'€' (U+20AC)", "€"],
  ["emoji (surrogate pair)", "\u{1f600}"],
  ["U+0080", "\u0080"],
  ["NUL", "\u0000"],
  ["space", " "],
  ["'+' (base64)", "+"],
  ["'1' then '0'", "10"],
  ["leading 1s then 'O'", "111O"],
  ["valid key + trailing space", VALID_KEY + " "],
  ["valid key + leading space", " " + VALID_KEY],
  ["valid key + newline", VALID_KEY + "\n"],
  ["valid key, 'l' in the middle", VALID_KEY.slice(0, 20) + "l" + VALID_KEY.slice(21)],
  ["valid key, 'é' last", VALID_KEY.slice(0, -1) + "é"],
  ["valid key, U+0131 in the middle (low byte '1')", VALID_KEY.slice(0, 10) + "ı" + VALID_KEY.slice(11)],
];
// Valid alphabet, wrong length for a key/signature: must decode exactly like bs58 (33 and 66 bytes for all 'z').
const ODD_VALID: Array<[string, string]> = [
  ["empty", ""],
  ["45 x 'z'", "z".repeat(45)],
  ["45 x '1'", "1".repeat(45)],
  ["45 chars mixed", "2".repeat(44) + "z"],
  ["89 x 'z'", "z".repeat(89)],
  ["89 x '1'", "1".repeat(89)],
  ["89 chars mixed", "1" + "Z".repeat(88)],
  ["600 x 'z' (> fastBase58 scratch 512)", "z".repeat(600)],
  ["600 chars, 100 leading '1'", "1".repeat(100) + "9".repeat(500)],
];

/** Interleaved timing: each round times every decoder once, back to back, so a load spike hits all of them
 * rather than one. Returns the median ops/s per decoder over `rounds`. */
function medianOpsPerSec(strs: string[], fns: Array<(s: string) => unknown>, rounds = 5): number[] {
  for (const fn of fns) for (const s of strs) fn(s); // warm up
  const rates: number[][] = fns.map(() => []);
  for (let r = 0; r < rounds; r++) {
    fns.forEach((fn, k) => {
      const t0 = performance.now();
      for (const s of strs) fn(s);
      rates[k].push(strs.length / ((performance.now() - t0) / 1000));
    });
  }
  return rates.map((xs) => xs.sort((a, b) => a - b)[Math.floor(rounds / 2)]);
}

describe("fast base58 decoders vs bs58 (differential)", () => {
  it("loads two distinct bs58 references, and bs58@4 is the copy @solana/web3.js uses", () => {
    expect(web3Require.resolve("bs58")).toMatch(/bs58@4\.0\.1/);
    expect(sharedRequire.resolve("bs58")).toMatch(/bs58@6\.0\.0/);
    expect(BS58_4.encode(new Uint8Array([0, 0, 1]))).toBe("112");
  });

  it("edge buffers: all-zero, leading-zero runs 1..32, one byte set to 0x00/0x01/0xff: 0 mismatches", () => {
    const bufs = edgeBuffers();
    // 65 all-zero (len 0..64) + 2 lens x 32 runs x 3 tails + (32 + 64) positions x 2 fills x 3 values
    expect(bufs.length).toBe(65 + 2 * 32 * 3 + (32 + 64) * 2 * 3);
    expect(diffBuffersFull(bufs).slice(0, 5)).toEqual([]);
    // "1" prefix count == leading zero bytes, the base58 rule both sides must keep.
    for (let z = 1; z <= 32; z++) {
      const lead = new Uint8Array(32);
      for (let j = z; j < 32; j++) lead[j] = 0xff;
      const enc = BS58_6.encode(lead);
      expect(enc.length - enc.replace(/^1+/, "").length).toBe(z);
    }
  });

  it(`seeded random buffers (${RANDOM_PER_LEN} x 32 B + ${RANDOM_PER_LEN} x 64 B, seed ${SEED}): 0 mismatches`, () => {
    const b32 = randomBuffers(32, RANDOM_PER_LEN, SEED);
    const b64 = randomBuffers(64, RANDOM_PER_LEN, SEED + 1);
    const bad = [
      ...diffBuffersFull(b32.slice(0, RANDOM_FULL_XCHECK)),
      ...diffBuffersFull(b64.slice(0, RANDOM_FULL_XCHECK)),
      ...diffBuffersLight(b32.slice(RANDOM_FULL_XCHECK)),
      ...diffBuffersLight(b64.slice(RANDOM_FULL_XCHECK)),
    ];
    expect(bad.slice(0, 5)).toEqual([]);
  }, FULL ? 600_000 : 10_000);

  it("every real base58 string in the committed fixtures (keys, signatures, ix data): 0 mismatches", () => {
    const real = realFixtureStrings();
    const lens = real.map((s) => BS58_6.decode(s).length);
    // Floors, not exact counts, so adding fixtures does not break this file.
    expect(lens.filter((n) => n === 32).length).toBeGreaterThanOrEqual(130);
    expect(lens.filter((n) => n === 64).length).toBeGreaterThanOrEqual(15);
    expect(lens.filter((n) => n !== 32 && n !== 64).length).toBeGreaterThanOrEqual(40); // ix data
    expect(diffStrings(real).slice(0, 5)).toEqual([]);
    // Same strings again, interleaved with other lengths, to catch state carried between calls (scratch reuse).
    const mixed: string[] = [];
    for (let i = 0; i < real.length; i++) mixed.push(real[i], real[real.length - 1 - i], "1".repeat(i % 5));
    expect(diffStrings(mixed).slice(0, 5)).toEqual([]);
  });

  it("invalid strings: bs58 throws, the fast decoders return null and never throw", () => {
    const rows = INVALID.map(([label, s]) => ({
      label,
      fastBase58: outcome(() => decodeBase58Fast(s)),
      matcherFill: outcome(() => matcherFillDecode(s)),
      bs58v6: outcome(() => BS58_6.decode(s)),
      bs58v4: outcome(() => BS58_4.decode(s)),
      bs58v6Unsafe: outcome(() => BS58_6.decodeUnsafe(s)),
    }));
    for (const r of rows) {
      expect(r, r.label).toEqual({ label: r.label, fastBase58: "null", matcherFill: "null", bs58v6: "throw", bs58v4: "throw", bs58v6Unsafe: "undefined" });
    }
  });

  it("every single UTF-16 code unit 0..0x2ff and a sample above: accepted exactly where bs58 accepts", () => {
    const strs: string[] = [];
    const add = (c: number) => strs.push(String.fromCharCode(c), VALID_KEY.slice(0, 7) + String.fromCharCode(c) + VALID_KEY.slice(8));
    for (let c = 0; c < 0x300; c++) add(c);
    for (let c = 0x300; c < 0x10000; c += 97) add(c);
    const want = strs.map((s) => {
      const r = outcome(() => BS58_6.decode(s));
      return r === "throw" ? "null" : r.slice(3);
    });
    expect(fastVs(strs, want, "vs bs58@6 accept/reject").slice(0, 5)).toEqual([]);
  });

  it("valid alphabet at odd lengths (empty, 45, 89, 600 chars): same bytes as bs58", () => {
    const strs = ODD_VALID.map(([, s]) => s);
    expect(diffStrings(strs).slice(0, 5)).toEqual([]);
    for (const [, dec] of FAST) {
      expect(dec("")).toEqual(new Uint8Array(0));
      expect(dec("z".repeat(45))!.length).toBe(33);
      expect(dec("z".repeat(89))!.length).toBe(66);
    }
  });

  it("fastBase58 decodes faster than both bs58 decoders (ops/s, median of 5, interleaved)", () => {
    const strs = [
      ...randomBuffers(32, 400, SEED + 2).map((b) => BS58_6.encode(b)),
      ...randomBuffers(64, 400, SEED + 3).map((b) => BS58_6.encode(b)),
    ];
    const [fast, mf, v6, v4] = medianOpsPerSec(strs, [
      decodeBase58Fast,
      matcherFillDecode,
      (s) => BS58_6.decode(s),
      (s) => BS58_4.decode(s),
    ]);
    // eslint-disable-next-line no-console
    console.log(
      `[fastBase58.diff] decode ops/s (400 x 32 B + 400 x 64 B, median of 5): fastBase58 ${fast.toFixed(0)}, ` +
        `matcherFill ${mf.toFixed(0)}, bs58@6 ${v6.toFixed(0)} (fast x${(fast / v6).toFixed(2)}), ` +
        `bs58@4 ${v4.toFixed(0)} (fast x${(fast / v4).toFixed(2)})`,
    );
    // Measured ~2-3x; the bound is only "faster", and interleaving keeps a load spike from landing on one side.
    expect(fast).toBeGreaterThan(v6);
    expect(fast).toBeGreaterThan(v4);
  });
});
