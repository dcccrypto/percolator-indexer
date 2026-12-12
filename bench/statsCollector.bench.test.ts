/**
 * StatsCollector cycle wall time (bench config only, not part of `pnpm test`).
 * Prints the median ms of 10 cycles over 50 markets. Nothing is asserted on the time:
 * it is a number to read on an idle machine, not a gate.
 *
 *   npx vitest run --config bench/vitest.bench.config.ts bench/statsCollector.bench.test.ts
 */
import { describe, it, expect } from 'vitest';
import { cycle } from '../tests/helpers/statsCollectorCycleHarness.js';

describe('StatsCollector cycle bench (50 markets)', () => {
  it('prints DB calls, RPC calls and wall ms per cycle (median of 10)', async () => {
    const runs = [];
    for (let i = 0; i < 10; i++) runs.push(await cycle());
    const med = (xs: number[]) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)];
    const out = { db: med(runs.map((r) => r.db)), rpc: med(runs.map((r) => r.rpc)), ms: +med(runs.map((r) => r.ms)).toFixed(2) };
    process.stderr.write(`BENCH statsCollector 50 markets: db=${out.db} rpc=${out.rpc} ms=${out.ms}\n`);
    expect(out.db).toBeGreaterThan(0);
  });
});
