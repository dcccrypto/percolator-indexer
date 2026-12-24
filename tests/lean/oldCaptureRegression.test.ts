/** The old Core-only capture (m1-local) decodes byte-for-byte the same whether or not the RC / Launcher / FeedRelay program ids are configured. */
import fs from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { decodeFixture, programs, txs } from "./fixture.js";
import { programsFromJson } from "../../src/lean/ingest.js";

const j = JSON.parse(fs.readFileSync(path.join(__dirname, "../fixtures/lean/journey/manifest.json"), "utf8"));
const J = (x: unknown) => JSON.stringify(x, (_k, v) => (typeof v === "bigint" ? `${v}n` : v));
const extra = programsFromJson({ core: ["x"], riskController: j.programs.riskController, launcher: j.programs.launcher, feedRelay: j.programs.feedRelay });
const withCompanions = { ...programs, riskController: extra.riskController, feedRelay: extra.feedRelay };
const withLauncher = { ...withCompanions, launcher: extra.launcher };

describe("old Core-only capture, new program sets configured", () => {
  it("with a Launcher configured the ONLY change is that a Core-direct CreateMarket is no longer listed (a market not made by the Launcher is not ours)", () => {
    let changed = 0;
    for (const t of txs) {
      const a = decodeFixture(t), b = decodeFixture(t, withLauncher);
      if (J(a) === J(b)) continue;
      changed++;
      expect(b.markets).toEqual([]);
      expect(a.markets.length).toBeGreaterThan(0);
      expect(b.events.map((e) => [e.kind, e.detail.listed, e.detail.via])).toEqual(a.events.map((e) => [e.kind, e.kind === "market_created" ? false : e.detail.listed, e.kind === "market_created" ? "core_direct" : e.detail.via]));
      expect(J({ ...b, markets: a.markets, events: a.events })).toBe(J(a));
    }
    expect(changed).toBeGreaterThan(0);
  });

  it("every transaction decodes identically (RC + FeedRelay configured)", () => {
    expect(txs.length).toBeGreaterThan(20);
    for (const t of txs) expect(J(decodeFixture(t, withCompanions)), t.signature).toBe(J(decodeFixture(t)));
  });
});
