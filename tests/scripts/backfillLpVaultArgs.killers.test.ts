/**
 * Mutation killers for src/scripts/backfillLpVaultArgs.ts (the LP-vault backfill argv parser and
 * the per-registry drain loop). Each test names the mutants it fails; on the base suite these
 * survived (J-20261124-IDX-REPORT-LPVAULTBACKFILLARGSDRAINMUT):
 *   A04  `--registry ""` accepted -> `only` is falsy -> the run covers EVERY vault (unscoped --write)
 *   D04  drain capped at 3 passes            -> history after pass 3 never folded
 *   D05  drain stops on a 1-signature pass   -> backlog left unfolded
 *   D07  drain stops on a 0-event pass       -> a run of failed / non-LP txs hides later deposits
 *   D14  drain stops when a pass folds < half the backlog
 *   D10  users folded by the FIRST pass dropped from the result (their positions never printed)
 * Pure functions only: no RPC, no DB.
 */
import { describe, it, expect, vi } from "vitest";
import { parseBackfillArgs, drainRegistry, type DrainResult } from "../../src/scripts/backfillLpVaultArgs.js";

const res = (o: Partial<DrainResult>): DrainResult => ({
  signatures: 0,
  backlog: 0,
  events: 0,
  users: [],
  reconciled: 0,
  reconcileSkipped: 0,
  ...o,
});

describe("parseBackfillArgs killers", () => {
  it("A04: rejects an empty --registry value (an empty string would select every vault)", () => {
    expect(() => parseBackfillArgs(["--write", "--registry", ""])).toThrow(/requires/);
  });
});

describe("drainRegistry killers", () => {
  it("D04/D05/D07/D14: keeps draining while each pass makes progress, even at 1 sig and 0 events per pass", async () => {
    const sync = vi
      .fn()
      .mockResolvedValueOnce(res({ signatures: 1, backlog: 5 }))
      .mockResolvedValueOnce(res({ signatures: 1, backlog: 4 }))
      .mockResolvedValueOnce(res({ signatures: 1, backlog: 3 }))
      .mockResolvedValueOnce(res({ signatures: 1, backlog: 2 }))
      .mockResolvedValueOnce(res({ signatures: 1, backlog: 1, events: 1, users: ["z"] }));
    const d = await drainRegistry(sync, "r");
    expect(sync).toHaveBeenCalledTimes(5);
    expect(d.passes).toBe(5);
    expect(d.events).toBe(1);
    expect([...d.users]).toEqual(["z"]);
  });

  it("D10: keeps the users folded by the first pass", async () => {
    const sync = vi
      .fn()
      .mockResolvedValueOnce(res({ signatures: 2, backlog: 3, events: 1, users: ["first"] }))
      .mockResolvedValueOnce(res({ signatures: 1, backlog: 1, events: 0, users: [] }));
    const d = await drainRegistry(sync, "r");
    expect([...d.users]).toEqual(["first"]);
  });
});
