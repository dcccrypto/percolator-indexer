import { defineConfig } from "vitest/config";

// Scratch config: includes the /tmp harness file and lets vite serve files outside the root.
export default defineConfig({
  server: { fs: { strict: false } },
  test: {
    include: ["/tmp/idx-diffref2/**/*.test.ts"],
    testTimeout: 900_000,
    env: { TRADE_RPC_MIN_INTERVAL_MS: "0" },
  },
});
