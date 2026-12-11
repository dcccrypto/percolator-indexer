import { defineConfig, mergeConfig } from "vitest/config";
import base from "./vitest.config";
// Variant OPT: pre-bundle the heavy deps with Vite's dep optimizer (one esbuild bundle per dep, cached in node_modules/.vite).
export default mergeConfig(base, defineConfig({
  test: {
    deps: {
      optimizer: {
        ssr: { enabled: true, include: ["@percolatorct/shared", "@percolatorct/sdk", "@solana/web3.js"] },
      },
    },
  },
}));
