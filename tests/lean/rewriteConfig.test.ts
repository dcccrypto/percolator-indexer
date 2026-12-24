/** coreRules "rewrite-v1": manifest, database binding, and what stays as it was for the older rules. */
import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { bindStoreRules, programsOf, resolveLeanConfig } from "../../src/lean/config.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";

const DEV = JSON.parse(readFileSync(new URL("./fixtures/stack-manifest.devnet.json", import.meta.url), "utf8"));
const id = DEV.programs.percolator.id;
const RW = {
  ...DEV,
  coreRules: "rewrite-v1",
  programs: {
    percolator: { id }, insurance_module: { id: DEV.programs.insurance_module.id }, reward_module: { id: DEV.programs.reward_module.id },
    launcher: { id: "NOT_DEPLOYED" }, feed_relay: { id: "NOT_DEPLOYED" }, risk_controller: { id: "NOT_DEPLOYED" }, propamm: { id: DEV.programs.oracle_amm_matcher.id },
  },
};

describe("rewrite-v1 configuration", () => {
  it("is a manifest rules value; the older two are unchanged", () => {
    expect(resolveLeanConfig(RW, {}).coreRules).toBe("rewrite-v1");
    expect(resolveLeanConfig(DEV, {}).coreRules).toBe("leg-v1");
    const old = programsOf({ ...DEV, coreRules: "portfolio-v1" });
    expect(old.coreRules).toBeUndefined();
    expect(old.programs.vault).toBe(DEV.programs.percolator_vault.id);
  });
  it("has no vault; only Core must be deployed, every add-on must be named", () => {
    const p = programsOf(RW);
    expect(p.coreRules).toBe("rewrite-v1");
    expect(p.programs).toEqual({ core: id, insurance: RW.programs.insurance_module.id, reward: RW.programs.reward_module.id, propAmm: RW.programs.propamm.id });
    expect(p.sources).toEqual([DEV.dex, RW.programs.insurance_module.id]);
    expect(programsOf(RW, { LEAN_SOURCE_CORE: "1" }).sources).toContain(id);
    const { propamm: _gone, ...rest } = RW.programs;
    expect(() => programsOf({ ...RW, programs: rest })).toThrow(/programs\.propamm/);
    expect(() => programsOf({ ...RW, programs: { ...RW.programs, percolator: { id: "NOT_DEPLOYED" } } })).toThrow(/percolator/);
  });
  it("reads a manifest as the deploy script (stack2) writes it", () => {
    const real = JSON.parse(readFileSync(new URL("./fixtures/stack-manifest.rewrite-local.json", import.meta.url), "utf8"));
    const p = programsOf(real);
    expect(p.programs).toEqual({ core: real.programs.percolator.id, insurance: real.programs.insurance_module.id, reward: real.programs.reward_module.id, launcher: real.programs.launcher.id,
      feedRelay: real.programs.feed_relay.id, riskController: real.programs.risk_controller.id, propAmm: real.programs.propamm.id });
    expect((p as any).manifestMarkets.map((m: any) => m.cfg)).toEqual(["BTC", "SOL", "ETH"].map((s) => real.markets[s].relayCfg));
    expect((p as any).matcherCtxs).toEqual([real.maker.ctx]);
  });
  it("a database holds one Core: old history (with or without the marker) is refused by a rewrite run and the other way", () => {
    const fresh = new LocalLeanStore(":memory:");
    bindStoreRules(fresh, "rewrite-v1");
    bindStoreRules(fresh, "rewrite-v1");
    expect(() => bindStoreRules(fresh, "portfolio-v1")).toThrow(/fresh --db/);
    const old = new LocalLeanStore(":memory:");
    old.markSeen("sig", 1); // history from before the marker
    expect(() => bindStoreRules(old, "rewrite-v1")).toThrow(/fresh --db/);
    bindStoreRules(old, "leg-v1");
    bindStoreRules(old, "portfolio-v1"); // the upgrade of the old stack keeps its database
  });
});
