/**
 * Cluster / endpoint configuration of the self-hosted Lean indexer (service.ts). Pure: no network, no file reads except through the `readFile` the caller passes.
 *
 * The same code runs on devnet and mainnet-beta; only the stack manifest and the environment change:
 *   - the cluster comes from the stack manifest (`network`: devnet | mainnet-beta) and `LEAN_CLUSTER` must agree with it (it is REQUIRED for mainnet-beta, so a mainnet
 *     manifest is never indexed by accident); the expected genesis hash is the cluster's own and must equal the manifest's `genesisHash`
 *   - a mainnet-beta manifest must be a release manifest: no UNSET / `<placeholder>` value anywhere, no mock price mode
 *   - the RPC endpoints are env only: devnet falls back to the public endpoints, mainnet-beta has NO default (LEAN_RPC_URL is required, https only)
 *   - CORS: devnet keeps the open default; mainnet-beta sends no CORS header unless LEAN_INDEXER_CORS_ORIGINS names the origins (or `*` on purpose)
 *   - the SQLite file is bound to one cluster (meta `genesis`): a devnet history is never continued on mainnet
 */
export const GENESIS = {
  devnet: "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG",
  "mainnet-beta": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d",
} as const;
export type LeanCluster = keyof typeof GENESIS;

const DEVNET_RPC = "https://api.devnet.solana.com";
const DEVNET_FALLBACK = "https://devnet.rpcpool.com";
const LOOPBACK = /^https?:\/\/(127\.0\.0\.1|localhost)(:|\/|$)/;

/** `mainnet` is accepted as an alias of `mainnet-beta` (the keeper and the app say mainnet) */
export function normalizeCluster(raw: unknown): LeanCluster | null {
  const v = String(raw ?? "").trim().toLowerCase();
  if (v === "devnet") return "devnet";
  if (v === "mainnet" || v === "mainnet-beta") return "mainnet-beta";
  return null;
}

export const isUnsetValue = (v: unknown) => typeof v === "string" && (/^\s*(unset|tbd|todo|changeme|not[_ -]?set)\s*$/i.test(v) || /^\s*<[^>]*>\s*$/.test(v));

/** every path of the manifest that is still UNSET / a `<placeholder>` */
export function unsetPaths(o: unknown, path = ""): string[] {
  if (o && typeof o === "object") return Object.entries(o).flatMap(([k, v]) => unsetPaths(v, path ? `${path}.${k}` : k));
  return isUnsetValue(o) ? [path] : [];
}
/** every path whose key or value names a mock price mode */
export function mockPaths(o: unknown, path = ""): string[] {
  if (o && typeof o === "object") return Object.entries(o).flatMap(([k, v]) => (/mock/i.test(k) ? [path ? `${path}.${k}` : k] : mockPaths(v, path ? `${path}.${k}` : k)));
  return typeof o === "string" && /mock/i.test(o) ? [path] : [];
}

/** Which Core rules the stack runs (manifest `coreRules`; missing = leg-v1). The indexer records what happened, so it decodes both alike. */
export const CORE_RULES = ["leg-v1", "portfolio-v1"] as const;
export type CoreRules = (typeof CORE_RULES)[number];

export interface LeanServiceConfig { cluster: LeanCluster; genesis: string; coreRules: CoreRules; urls: string[]; corsOrigins: string[] | null }

/** Throws on any mismatch: the service must not start. */
export function resolveLeanConfig(stack: any, env: Readonly<Record<string, string | undefined>>, readFile: (p: string) => string | null = () => null): LeanServiceConfig {
  if (!stack || typeof stack !== "object" || stack.schema !== "percolator-lean-stack/1") throw new Error("the stack manifest is not a percolator-lean-stack/1 manifest");
  const cluster = normalizeCluster(stack.network);
  if (!cluster) throw new Error(`the stack manifest names no known network (devnet | mainnet-beta), got ${JSON.stringify(stack.network)}`);
  const envRaw = (env.LEAN_CLUSTER ?? "").trim();
  const envCluster = envRaw ? normalizeCluster(envRaw) : null;
  if (envRaw && !envCluster) throw new Error(`LEAN_CLUSTER must be devnet | mainnet-beta, got ${JSON.stringify(envRaw)}`);
  if (envCluster && envCluster !== cluster) throw new Error(`LEAN_CLUSTER=${envCluster} but the stack manifest is ${cluster}: refusing`);
  if (cluster === "mainnet-beta" && !envCluster) throw new Error("a mainnet-beta stack manifest needs LEAN_CLUSTER=mainnet-beta (explicit on purpose)");
  const genesis = GENESIS[cluster];
  if (stack.genesisHash !== genesis) throw new Error(`the stack manifest genesisHash (${JSON.stringify(stack.genesisHash)}) is not ${cluster}'s (${genesis}): refusing`);
  if (cluster === "mainnet-beta") {
    const unset = unsetPaths(stack);
    if (unset.length) throw new Error(`the mainnet-beta stack manifest still has ${unset.length} UNSET value(s) (first: ${unset[0]}): refusing`);
    const mock = mockPaths(stack);
    if (mock.length) throw new Error(`the mainnet-beta stack manifest carries a mock mode (${mock[0]}): refusing`);
  }

  const coreRules = (stack.coreRules === undefined ? "leg-v1" : stack.coreRules) as CoreRules;
  if (!CORE_RULES.includes(coreRules)) throw new Error(`the stack manifest coreRules must be ${CORE_RULES.join(" | ")}, got ${JSON.stringify(stack.coreRules)}`);

  const urls: string[] = [];
  const primary = env.LEAN_RPC_URL?.trim();
  if (primary) urls.push(primary);
  else if (cluster === "devnet") urls.push(DEVNET_RPC);
  else throw new Error("LEAN_RPC_URL is required on mainnet-beta (no default endpoint)");
  const fb = env.LEAN_RPC_FALLBACKS;
  const listed = (fb === undefined ? (cluster === "devnet" ? DEVNET_FALLBACK : "") : fb).split(",").map((s) => s.trim()).filter((s) => s && s !== "off");
  urls.push(...listed);
  const fbFile = env.LEAN_RPC_FALLBACK_FILE?.trim();
  if (fbFile) { const t = readFile(fbFile)?.split("\n")[0].trim(); if (t) urls.push(t); }
  const uniq = [...new Set(urls)];
  for (const u of uniq) {
    if (!/^https?:\/\//.test(u)) throw new Error("an RPC endpoint is not an http(s) url");
    if (cluster === "mainnet-beta" && !u.startsWith("https://") && !LOOPBACK.test(u)) throw new Error("mainnet-beta RPC endpoints must be https (a key would travel in clear)");
  }

  const cors = env.LEAN_INDEXER_CORS_ORIGINS?.trim();
  const corsOrigins = cors ? cors.split(",").map((s) => s.trim()).filter(Boolean) : cluster === "devnet" ? ["*"] : null;
  return { cluster, genesis, coreRules, urls: uniq, corsOrigins };
}

/** the Access-Control-Allow-Origin value for a request origin, or null (no header) */
export function corsHeader(origins: string[] | null, origin: string | undefined): string | null {
  if (!origins) return null;
  if (origins.includes("*")) return "*";
  return origin && origins.includes(origin) ? origin : null;
}

/** The store belongs to ONE cluster. A store with history but no marker (made before this guard) can only be a devnet store. */
export function bindStoreCluster(store: { getMeta(k: string): string | null; setMeta(k: string, v: string): void; hasHistory(): boolean }, cfg: { cluster: LeanCluster; genesis: string }): void {
  const g = store.getMeta("genesis");
  if (g !== null) { if (g !== cfg.genesis) throw new Error(`the database belongs to another cluster (genesis ${g.slice(0, 8)}...), this run is ${cfg.cluster}: refusing (use a separate --db per cluster)`); return; }
  if (store.hasHistory() && cfg.cluster !== "devnet") throw new Error(`the database has history from before cluster binding (devnet) and this run is ${cfg.cluster}: refusing (use a fresh --db)`);
  store.setMeta("genesis", cfg.genesis);
}

/** The store belongs to ONE dex (audit I-1, N6): the account lookups of the position context are not filtered by dex, so rows of another dex would be read as the stack's. */
export function bindStoreDex(store: { getMeta(k: string): string | null; setMeta(k: string, v: string): void; recordedDexes(): string[] }, dex: string): void {
  const d = store.getMeta("dex");
  if (d !== null) { if (d !== dex) throw new Error(`the database belongs to another dex (${d.slice(0, 8)}...), this run is configured for ${dex.slice(0, 8)}...: refusing (use a fresh --db after a dex redeploy)`); return; }
  const other = store.recordedDexes().find((x) => x !== dex); // a store from before this guard: its dex_init rows name the dex it holds
  if (other) throw new Error(`the database already holds rows of another dex (${other.slice(0, 8)}...), this run is configured for ${dex.slice(0, 8)}...: refusing (use a fresh --db)`);
  store.setMeta("dex", dex);
}

const isDeployed = (p: any) => !!p && typeof p.id === "string" && p.id !== "NOT_DEPLOYED" && !isUnsetValue(p.id);
const B58 = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;

/** program ids come from the stack manifest only. RiskController may be left out of a release (NOT_DEPLOYED): it is then neither decoded nor polled. */
export function programsOf(stack: any): { programs: Record<string, string>; sources: string[]; dex: string; relayKUnitsFromSlot?: number } {
  const need = (k: string): string => {
    const p = stack.programs?.[k];
    if (!isDeployed(p) || !B58.test(p.id)) throw new Error(`the stack manifest has no usable programs.${k}.id`);
    return p.id;
  };
  const programs: Record<string, string> = { core: need("percolator"), vault: need("percolator_vault"), insurance: need("insurance_module"), reward: need("reward_module"), launcher: need("launcher"), feedRelay: need("feed_relay") };
  if (!stack.programs || !("risk_controller" in stack.programs)) throw new Error("the stack manifest has no programs.risk_controller entry (use id NOT_DEPLOYED to leave RiskController out of a release explicitly)"); // an absent entry is a typo, not a decision
  if (isDeployed(stack.programs.risk_controller)) programs.riskController = need("risk_controller");
  const dex = stack.dex;
  if (typeof dex !== "string" || !B58.test(dex)) throw new Error("the stack manifest has no usable dex");
  // vault and insurance are listed too: their withdraw-queue ops (request / cancel / forfeit) name no Dex, so the Dex listing never shows them
  // the slot of the program upgrade that moved the relay's funding to K units; the logs look the same before and after, so the manifest has to say it
  const k = stack.relayKUnitsFromSlot;
  if (k !== undefined && !(Number.isSafeInteger(k) && k >= 0)) throw new Error("the stack manifest relayKUnitsFromSlot must be a slot number");
  return { ...(k !== undefined ? { relayKUnitsFromSlot: k as number } : {}), programs, dex, sources: [dex, programs.launcher, ...(programs.riskController ? [programs.riskController] : []), programs.vault, programs.insurance] };
}
