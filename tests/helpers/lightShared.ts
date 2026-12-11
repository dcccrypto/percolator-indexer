/**
 * Narrow stand-in for the `@percolatorct/shared` barrel, for parser/layout tests that only need a few pure helpers.
 *
 * The barrel pulls in the DB client, Sentry, config validation, the Solana utils and more (about 20 s of import on a loaded
 * host); the helpers below live in two import-free modules of the same package, so the REAL functions are re-exported from
 * there. Only `captureException` is replaced with a no-op (the real one needs Sentry and does nothing without a DSN).
 *
 * Use: vi.mock("@percolatorct/shared", () => import("../helpers/lightShared.js"));
 */
export { parseTradeSize, decodeBase58 } from "@percolatorct/shared/dist/utils/binary.js";
export { createLogger } from "@percolatorct/shared/dist/logger.js";
export const captureException = (): void => {};
