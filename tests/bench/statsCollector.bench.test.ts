/**
 * StatsCollector cycle check (suite). One full cycle for 50 markets with counting stubs
 * (harness: tests/helpers/statsCollectorCycleHarness.ts). Asserts load-independent facts only:
 * the exact number of DB and RPC calls and the exact rows written. No wall-clock assertion.
 * Wall ms per cycle lives in bench/statsCollector.bench.test.ts (bench config, not the suite):
 *   npx vitest run --config bench/vitest.bench.config.ts bench/statsCollector.bench.test.ts
 */
import { describe, it, expect } from 'vitest';
import { cycle } from '../helpers/statsCollectorCycleHarness.js';

describe('StatsCollector cycle bench (50 markets)', () => {
  it('makes exactly 5 DB calls and 3 RPC calls for a 50-market cycle (batched, not per market)', async () => {
    // Measured on d55fbca: 5 DB calls, 3 RPC calls for 50 markets. Batched, so a per-market call
    // (db >= 55) fails this.
    const r = await cycle();
    expect({ db: r.db, rpc: r.rpc }).toEqual({ db: 5, rpc: 3 });
  });

  it('writes exactly the expected rows (equality across refactors)', async () => {
    const r = await cycle();
    const slabs = [...r.markets.keys()];
    const patches = r.rows.map((x) => JSON.parse(x as string));
    const closes = patches.filter((p) => p.k === 'update' && p.patch.status === 'closed').map((p) => p.slab).sort();
    const reenables = patches.filter((p) => p.k === 'update' && p.patch.status === 'active').map((p) => p.slab).sort();
    const upserts = patches.filter((p) => p.k === 'upsert');
    expect(closes).toEqual([...slabs.slice(48, 50)].sort());
    expect(reenables).toEqual([...slabs.slice(45, 48)].sort());
    expect(upserts).toHaveLength(35);
    expect(patches).toHaveLength(35 + 2 + 3);
    // Golden: full multiset of rows, slab names replaced by index so it is stable.
    const idx = new Map(slabs.map((s, i) => [s, i]));
    const golden = patches
      .map((p) => JSON.stringify({ ...p, slab: undefined, slab_address: undefined, i: idx.get(p.slab ?? p.slab_address) }))
      .sort();
    expect(golden).toMatchSnapshot();
  });
});
