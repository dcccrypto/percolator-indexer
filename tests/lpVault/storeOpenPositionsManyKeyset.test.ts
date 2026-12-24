import { describe, it, expect } from "vitest";
import type { SupabaseClient } from "@supabase/supabase-js";
import { SupabaseLpVaultStore } from "../../src/lpVault/store.js";

type Row = { registry: string; user_wallet: string; lp_shares: string };

/** Fake PostgREST for lp_vault_positions: in/order/range plus the composite (registry, user_wallet) keyset `or`, a max_rows cap, and a hook before each query. */
function fakeDb(all: Row[], opts: { maxRows?: number; beforeQuery?: (n: number, rows: Row[]) => void } = {}) {
  let n = 0;
  const db = {
    from() {
      let from = 0, to = Infinity;
      let regs: string[] | null = null;
      let after: [string, string] | null = null;
      const q: Record<string, unknown> = {};
      for (const op of ["select", "eq"]) q[op] = () => q;
      q.order = () => q;
      q.in = (_c: string, v: string[]) => ((regs = v), q);
      q.or = (expr: string) => {
        const m = /^registry\.gt\.([^,]+),and\(registry\.eq\.([^,]+),user_wallet\.gt\.([^)]+)\)$/.exec(expr);
        if (m) after = [m[1]!, m[3]!];
        return q;
      };
      q.range = (a: number, b: number) => ((from = a), (to = b), q);
      q.then = (res: (v: unknown) => unknown) => {
        opts.beforeQuery?.(n++, all);
        let rows = all.filter((r) => regs === null || regs.includes(r.registry));
        rows.sort((x, y) => (x.registry === y.registry ? x.user_wallet.localeCompare(y.user_wallet) : x.registry.localeCompare(y.registry)));
        if (after) {
          const [r0, u0] = after;
          rows = rows.filter((r) => r.registry > r0 || (r.registry === r0 && r.user_wallet > u0));
        }
        rows = rows.slice(from, Math.min(to, from + (opts.maxRows ?? 1e9) - 1) + 1);
        return Promise.resolve({ data: rows, error: null }).then(res);
      };
      return q;
    },
  };
  return db as unknown as SupabaseClient;
}
const w = (i: number) => `u${String(i).padStart(8, "0")}`;

describe("listOpenPositionsMany under concurrent change", () => {
  it("does not skip a still-open position when an earlier row closes between pages", async () => {
    const all: Row[] = [];
    for (const reg of ["RA", "RB"]) for (let i = 0; i < 1500; i++) all.push({ registry: reg, user_wallet: w(i), lp_shares: "1" });
    const db = fakeDb(all, {
      beforeQuery: (n, rows) => {
        if (n === 1) rows.splice(5, 1); // RA/u5 zeroed (leaves the lp_shares>0 filter) after page 1
      },
    });
    const out = await new SupabaseLpVaultStore(db).listOpenPositionsMany("devnet", ["RA", "RB"]);
    const got = new Set(out.map((r) => `${r.registry}/${r.user_wallet}`));
    for (const reg of ["RA", "RB"]) for (let i = 0; i < 1500; i++) if (!(reg === "RA" && i === 5)) expect(got.has(`${reg}/${w(i)}`)).toBe(true);
  });

  it("pages across a registry boundary under a max_rows cap without duplicates or gaps", async () => {
    const all: Row[] = [];
    for (const reg of ["RA", "RB", "RC"]) for (let i = 0; i < 700; i++) all.push({ registry: reg, user_wallet: w(i), lp_shares: "1" });
    const out = await new SupabaseLpVaultStore(fakeDb(all, { maxRows: 1000 })).listOpenPositionsMany("devnet", ["RA", "RB", "RC"]);
    expect(out).toHaveLength(2100);
    expect(new Set(out.map((r) => `${r.registry}/${r.user_wallet}`)).size).toBe(2100);
  });
});
