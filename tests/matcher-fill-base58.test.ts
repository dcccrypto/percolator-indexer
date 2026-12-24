/**
 * decodeBase58Fast (matcherFill.ts) must be byte-identical to the shared decodeBase58 it replaced on the
 * parse path: over every instruction-data string in the recorded fixtures, random buffers, and edge cases.
 */
import { describe, it, expect } from "vitest";
import { readFileSync, readdirSync } from "node:fs";
import { decodeBase58 } from "@percolatorct/shared";
import { decodeBase58Fast } from "../src/parsers/matcherFill.js";

const ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
function encode(bytes: Uint8Array): string {
  let zeros = 0;
  while (zeros < bytes.length && bytes[zeros] === 0) zeros++;
  const digits: number[] = [];
  for (let i = zeros; i < bytes.length; i++) {
    let carry = bytes[i];
    for (let j = 0; j < digits.length; j++) {
      carry += digits[j] << 8;
      digits[j] = carry % 58;
      carry = (carry / 58) | 0;
    }
    while (carry > 0) {
      digits.push(carry % 58);
      carry = (carry / 58) | 0;
    }
  }
  return "1".repeat(zeros) + digits.reverse().map((d) => ALPHABET[d]).join("");
}

function collectData(o: unknown, out: Set<string>): void {
  if (Array.isArray(o)) o.forEach((x) => collectData(x, out));
  else if (o && typeof o === "object") {
    for (const [k, v] of Object.entries(o)) {
      if (k === "data" && typeof v === "string") out.add(v);
      else collectData(v, out);
    }
  }
}

describe("decodeBase58Fast == shared decodeBase58", () => {
  it("every instruction data string in tests/fixtures/tradecpi", () => {
    const dir = new URL("./fixtures/tradecpi/", import.meta.url);
    const all = new Set<string>();
    for (const n of readdirSync(dir).filter((x) => x.endsWith(".json"))) collectData(JSON.parse(readFileSync(new URL(n, dir), "utf8")), all);
    expect(all.size).toBeGreaterThan(20);
    for (const s of all) expect(decodeBase58Fast(s), s).toEqual(decodeBase58(s));
  });

  // Cost (profiled, 400 buffers of 0..119 bytes): the test's own O(n^2) encode() plus the shared decoder, run
  // 4 decodes per buffer, ~1.2-3.1 s under load. Default is a smaller seeded sweep plus every edge length.
  // MATCHER_FILL_B58_FULL=1 runs the original 400-buffer sweep.
  const FULL = process.env.MATCHER_FILL_B58_FULL === "1";
  function check(b: Uint8Array): void {
    const s = encode(b);
    const fast = decodeBase58Fast(s);
    expect(fast).toEqual(decodeBase58(s));
    expect(fast).toEqual(b);
  }

  it("random buffers (with leading zeros) round-trip and match", { timeout: 60_000 }, () => {
    let seed = 12345;
    const rnd = () => ((seed = (seed * 1103515245 + 12345) & 0x7fffffff) >>> 0) / 0x7fffffff;
    for (let t = 0; t < (FULL ? 400 : 60); t++) {
      const len = Math.floor(rnd() * 120);
      const b = Uint8Array.from({ length: len }, () => Math.floor(rnd() * 256));
      const zeros = Math.floor(rnd() * 4);
      for (let z = 0; z < Math.min(zeros, len); z++) b[z] = 0;
      check(b);
    }
  });

  it("edge lengths 0..4, 31/32/33 (key size) and 64/65 (signature size) bytes with 0..3 leading zeros, 0x00/0xff fill", () => {
    let seed = 777;
    const rnd = () => ((seed = (seed * 1103515245 + 12345) & 0x7fffffff) >>> 0) / 0x7fffffff;
    for (const len of [0, 1, 2, 3, 4, 31, 32, 33, 64, 65]) {
      for (let zeros = 0; zeros <= 3; zeros++) {
        for (const fill of ["rand", 0, 255] as const) {
          const b = Uint8Array.from({ length: len }, () => (fill === "rand" ? Math.floor(rnd() * 256) : fill));
          for (let z = 0; z < Math.min(zeros, len); z++) b[z] = 0;
          if (len > zeros && fill === 0) b[len - 1] = 1;
          check(b);
          if (fill === 0) check(new Uint8Array(len)); // all-zero value of this length
        }
      }
    }
  });

  it("edge cases: empty, all ones, zero value, invalid characters, non-strings", () => {
    for (const s of ["", "1", "11", "111", "2", "12", "z", "zzzzzzzzzz", "1zzz", "0", "O", "I", "l", "a b", "abé", "\u{1F600}", "11O"]) {
      expect(decodeBase58Fast(s), JSON.stringify(s)).toEqual(decodeBase58(s));
    }
    expect(decodeBase58Fast(undefined as unknown as string)).toBeNull();
  });
});
