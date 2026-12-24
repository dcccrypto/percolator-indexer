/**
 * Light stand-in for the `@percolatorct/shared` barrel, for vi.mock factories (use via `await import("./helpers/lightShared.js")`
 * inside the factory). The barrel pulls sentry, supabase, the Solana send utils and the alerts stack: a cold import of ~10-40 s
 * under suite load per test file. This builds the module from the five dist files that carry real logic the tests rely on
 * (config, logger, event bus, base58 and trade-size decoders) and makes every other export throw if it is ever reached, so a new
 * dependency on it fails loudly instead of silently no-op-ing.
 */
const DIST = "@percolatorct/shared/dist";

export async function lightSharedBase() {
  const { config } = await import(/* @vite-ignore */ `${DIST}/config.js`);
  const { createLogger } = await import(/* @vite-ignore */ `${DIST}/logger.js`);
  const { eventBus } = await import(/* @vite-ignore */ `${DIST}/services/events.js`);
  const { decodeBase58, parseTradeSize } = await import(/* @vite-ignore */ `${DIST}/utils/binary.js`);
  const unstubbed = (name: string) => () => { throw new Error(`@percolatorct/shared.${name} is not stubbed (tests/helpers/lightShared.ts)`); };
  return {
    config, createLogger, eventBus, decodeBase58, parseTradeSize,
    getSupabase: unstubbed("getSupabase"), getFallbackConnection: unstubbed("getFallbackConnection"), getPrimaryConnection: unstubbed("getPrimaryConnection"),
    getNetwork: unstubbed("getNetwork"), initSentry: unstubbed("initSentry"), sendCriticalAlert: unstubbed("sendCriticalAlert"),
    sendInfoAlert: unstubbed("sendInfoAlert"), createAtlasWs: unstubbed("createAtlasWs"),
    getConnection: unstubbed("getConnection"), withRetry: unstubbed("withRetry"), captureException: unstubbed("captureException"),
  };
}
