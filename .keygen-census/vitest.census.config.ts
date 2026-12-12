import { defineConfig, mergeConfig } from "vitest/config";
import base from "../vitest.config.ts";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
export default mergeConfig(
  base,
  defineConfig({
    root,
    test: { setupFiles: [fileURLToPath(new URL("./setup.ts", import.meta.url))] },
  }),
);
