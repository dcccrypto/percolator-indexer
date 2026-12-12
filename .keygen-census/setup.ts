// Keygen census: wraps Keypair.generate / fromSeed / fromSecretKey and tallies calls + ms per test file.
// Not part of the repo; loaded only via .keygen-census/vitest.census.config.ts.
import { afterAll, expect } from "vitest";
import { Keypair } from "@solana/web3.js";
import { appendFileSync } from "node:fs";
import { performance } from "node:perf_hooks";

const OUT = process.env.KEYGEN_CENSUS_OUT ?? "/tmp/keygen-census.jsonl";
const g = globalThis as any;
const K = Keypair as any;
const MARK = Symbol.for("keygenCensusPatched");

type Tally = { calls: number; ms: number; max: number; first: number };
const z = (): Tally => ({ calls: 0, ms: 0, max: 0, first: 0 });
const fresh = () => ({ generate: z(), fromSeed: z(), fromSecretKey: z() }) as Record<string, Tally>;
g.__keygenTally = fresh();

if (!K[MARK]) {
  for (const name of ["generate", "fromSeed", "fromSecretKey"]) {
    const orig = K[name];
    K[name] = function (this: unknown, ...args: unknown[]) {
      const t0 = performance.now();
      try {
        return orig.apply(this, args);
      } finally {
        const dt = performance.now() - t0;
        const t = g.__keygenTally[name];
        t.calls++;
        t.ms += dt;
        if (dt > t.max) t.max = dt;
        if (t.calls === 1) t.first = dt;
      }
    };
  }
  K[MARK] = true;
}

afterAll(() => {
  const file = expect.getState().testPath ?? "unknown";
  appendFileSync(OUT, JSON.stringify({ file, pid: process.pid, ...g.__keygenTally }) + "\n");
  g.__keygenTally = fresh();
});
