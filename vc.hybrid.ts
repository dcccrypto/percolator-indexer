import fs from "node:fs";
import { defineConfig } from "vitest/config";
// Variant HYBRID: files with no mocks/spies/timers/env/global writes share one module graph per worker
// (isolate:false), so the heavy deps load once per worker; every other file stays isolated.
// Standalone (no extends) so the base include glob is not concatenated into both projects.
const { iso, shared } = JSON.parse(fs.readFileSync("perf-scratch/classes.json", "utf8"));
const common = { testTimeout: 10_000, env: { TRADE_RPC_MIN_INTERVAL_MS: "0" } };
export default defineConfig({
  test: {
    ...common,
    projects: [
      { test: { ...common, name: "iso", include: iso } },
      { test: { ...common, name: "shared", include: shared, isolate: false } },
    ],
  },
});
