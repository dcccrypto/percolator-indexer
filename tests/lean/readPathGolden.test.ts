/**
 * Replay equality (data-path-1224): recorded chain data (real transactions: the classic journey and the rewrite-v1 world) goes through the store and the API,
 * and every table and every API answer must equal what the code BEFORE the read-path work produced (tests/lean/fixtures/readpath-golden.json, made by
 * bench/data-path/golden-gen.ts on commit 0f4c84f). Additive fields (markAgeMs, indexedAt) and key order are ignored.
 * Renewed in #597: a close by Core Op 12 / 15 (the takeover, and the liquidation that a wallet sent itself) names no wallet of the loser, so it has no row and no liquidation event now, only an unresolved_fill that says so. Nothing else moved.
 * And once more in #597: the table `meta` has one row more, the mark of the decoder that made the file (local-store.ts, `DECODER`). No other table and no answer moved.
 * And in the change after #597: `meta` has one row more per source, up to which slot it was read (live.ts, `listed:`). No other table and no answer moved.
 * And in #601: under rewrite-v1, a fill whose fee could not be attributed writes `trades.fee: null` (matching `fee_atoms: null`) instead of 0. Only `rewrite-world` trades moved.
 * With the repairs after #597 the mark is another one; again nothing else moved.
 * A change that moves a row or an answer on purpose must regenerate the file in the same commit and say why.
 */
import fs from "node:fs";
import { describe, expect, it, vi } from "vitest";

vi.mock("@percolatorct/shared", async (orig) => {
  const actual = await orig<typeof import("@percolatorct/shared")>();
  return { ...actual, getNetwork: vi.fn(() => "devnet"), getSupabase: vi.fn(() => ({})), captureException: vi.fn() };
});
process.env.NETWORK ??= "devnet";

import { replay } from "../../bench/data-path/replay-lib.js";
import { digests } from "../../bench/data-path/golden.js";

describe("replay equality with the code before the read-path work", () => {
  const golden = JSON.parse(fs.readFileSync(new URL("./fixtures/readpath-golden.json", import.meta.url), "utf8"));
  it("every table and every API answer is the same", async () => {
    const now = digests(await replay());
    for (const label of Object.keys(golden)) {
      expect(Object.keys(now[label].tables), `${label} tables`).toEqual(Object.keys(golden[label].tables));
      for (const t of Object.keys(golden[label].tables)) expect(now[label].tables[t], `${label} table ${t}`).toEqual(golden[label].tables[t]);
      expect(Object.keys(now[label].answers).length, `${label} answers`).toBe(Object.keys(golden[label].answers).length);
      for (const p of Object.keys(golden[label].answers)) expect(now[label].answers[p], `${label} ${p}`).toBe(golden[label].answers[p]);
    }
    expect(Object.keys(golden).sort()).toEqual(["classic-journey", "rewrite-world"]);
    expect(golden["rewrite-world"].tables.trades.rows).toBeGreaterThan(5);
  }, 60_000);
});
