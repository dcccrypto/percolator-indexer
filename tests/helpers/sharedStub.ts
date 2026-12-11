/**
 * Explicit stand-in for `@percolatorct/shared` in the TradeIndexer specs.
 *
 * `vi.mock("@percolatorct/shared", async (orig) => ({ ...(await orig()), ... }))` loads the whole package
 * (Sentry, supabase-js, ws, alerts, ...) just to override five names, and that import was 2-4 s of every
 * file's wall time. The indexer reads only the names below from the package, so list them.
 * decodeBase58 / parseTradeSize are the real pure helpers (deep import, no side-effect modules).
 *
 * Usage (the factory must be async because vi.mock is hoisted above imports):
 *   vi.mock("@percolatorct/shared", async () => (await import("../helpers/sharedStub.js")).sharedStub({ ... }));
 */
import { decodeBase58, parseTradeSize } from "@percolatorct/shared/dist/utils/binary.js";

const noop = () => undefined;

export function sharedStub(over: Record<string, unknown> = {}) {
  return {
    config: { allProgramIds: [] as string[] },
    getConnection: () => ({}),
    getSupabase: () => {
      throw new Error("sharedStub: getSupabase() called; mock the db module instead");
    },
    withRetry: async (fn: () => Promise<unknown>) => fn(),
    createLogger: () => ({ info: noop, warn: noop, error: noop, debug: noop }),
    captureException: noop,
    eventBus: { on: noop, off: noop, publish: noop },
    decodeBase58,
    parseTradeSize,
    ...over,
  };
}
