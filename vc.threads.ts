import { defineConfig, mergeConfig } from "vitest/config";
import base from "./vitest.config";
// Variant THREADS: worker_threads pool instead of child-process forks.
export default mergeConfig(base, defineConfig({ test: { pool: "threads" } }));
