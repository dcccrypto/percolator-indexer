/**
 * Percolator-Lean wire layouts: instruction opcodes, account sizes/magics and the byte offsets the decoder reads.
 *
 * SOURCE (kept verbatim where possible; Apache-2.0, (c) Anatoly Yakovenko):
 *   aeyakovenko/percolator-cli @ e522b980 `src/lean/constants.ts` (IX :152-159, MAGIC :37-44, sizes :56-71, DexOff :76-79,
 *   MktOff :84-91, PflOff :94-97, LegOff :99-102, AmmOff :112-118, PV_* `src/lean/percolator-vault.ts` :78-106), which is the
 *   client of the DEPLOYED ABI (percolator-lean d8dee78, lean-svm 4adb202; abi.ts LEAN_CODE).
 *   Cross-checked against percolator-lean d8dee78 `Percolator/Layout.lean` (IxOp :419-443; Dex :120-126; Market :135-166;
 *   Portfolio :185-188; Leg :196-198): every offset used here equals the Lean `@ N` annotation.
 * The Lean Core emits NO events (percolator-lean ARCHITECTURE.md §2 "Core events"): everything the indexer knows about a Core
 * transaction comes from instruction data, the transaction's own meta and the PRE/POST state of the accounts it names.
 */

/** Core opcodes (`IxOp`, Layout.lean:419-443). 1, 3, 15, 18 and 20 do not exist (123 invalidInstruction). */
export const CORE_OP = {
  InitDex: 0,
  CreateMarket: 2,
  UpdateOracle: 4,
  InitPortfolio: 5,
  DepositCollateral: 6,
  WithdrawCollateral: 7,
  DepositInsurance: 8,
  WithdrawInsurance: 9,
  RefreshLeg: 10,
  Trade: 11,
  Liquidate: 12,
  ClearDeadLeg: 13,
  StartWindDown: 14,
  ResolveMarket: 16,
  ClaimResolved: 17,
  CloseAccount: 19,
  ClaimReward: 21,
  SetPortfolioMatcher: 22,
  TradeWithMatcher: 23,
  DepositBuffer: 24,
  WithdrawBuffer: 25,
} as const;

/** PercolatorVault opcodes (percolator-cli src/lean/percolator-vault.ts:97). */
export const VAULT_OP = {
  InitVault: 0,
  SetVaultMatcher: 1,
  DepositVault: 2,
  WithdrawVault: 3,
  VaultTakeoverLiquidate: 4,
  RequestWithdrawVault: 5,
  CancelWithdrawVault: 6,
  RequestVaultAmmExit: 7,
  CancelVaultAmmExit: 8,
  SettleMaturedWithdrawVault: 9,
} as const;

/** InsuranceModule opcodes (InsuranceModule.lean `dispatch`); 6 Forfeit exists from the repin to upstream 7c96c4eb. */
export const INS_OP = { InitPool: 0, Deposit: 1, Withdraw: 2, CloseReceipt: 3, RequestWithdraw: 4, CancelWithdraw: 5, Forfeit: 6 } as const;

export const POS_SCALE = 1_000_000n;
export const MAX_LEGS = 8;

export const MAGIC = {
  DEX: 0x58454450, // "PDEX"
  MARKET: 0x50544b4d, // "MKTP"
  PORTFOLIO: 0x4f4c4650, // "PFLO"
  MRET: 0x5445524d, // "MRET": OracleAmm ctx / MatcherReturn header
  PVAULT: 0x544c5650, // "PVLT"
  PVREC: 0x524c5650, // "PVLR"
  REWARD: 0x4d574552, // "REWM"
} as const;

export const DEX_SIZE = 136;
export const MARKET_SIZE = 464;
export const PORTFOLIO_SIZE = 976;
export const ORACLE_AMM_CTX_SIZE = 1856;
/** Vault and RewardCfg accounts grow with the repin (Vault/Impl/Layout.lean `PvOff`, Reward/Impl/Layout.lean `RewOff`): both sizes are read. */
export const PV_VAULT_SIZES: readonly number[] = [304, 320];
export const REWARD_CFG_SIZES: readonly number[] = [400, 408];
export const PV_RECEIPT_SIZE = 152;

export const DexOff = { magic: 0, quoteMint: 8, vaultPda: 40, nextMarketId: 72, vaultBalance: 88, totalCapital: 96, totalRewards: 120 } as const;

export const MktOff = {
  magic: 0, status: 4, marketId: 8, dex: 16, oracleAuth: 48, markPrice: 80, lastOracleSlot: 88, windDownSlot: 96, imBps: 128, mmBps: 136, liqFeeBps: 144,
  tradeFeeBps: 152, maxMoveBps: 160, maxOi: 168, oiLong: 208, oiShort: 216, rewardAccrued: 304, rewardRecipient: 312,
} as const;

/** Portfolio (976 B): 144 B header + 8 leg slots of 104 B. */
export const PflOff = { magic: 0, totalLockedMm: 16, dex: 24, owner: 56, capital: 88, matcherCtx: 112, headerSize: 144, legStride: 104 } as const;
export const LegOff = { active: 0, side: 1, marketId: 8, market: 16, rawBasis: 48, lockedMm: 96 } as const;

/** Matcher ctx header the Core validates after every TradeWithMatcher CPI: `MRET` magic @0, status @4, seq @8, then one
 *  (execPrice u64, fillQty u64) quote slot per leg from @16 (TradeAndLiqOps.lean `validateMatcherHeader` :470-475 and
 *  `settleMatcherOffersLoop` reading `mcData + 16 + i * 16`). */
export const CtxOff = { magic: 0, status: 4, seq: 8, quotesBase: 16, quoteStride: 16 } as const;

/** The request the Core CPIs into the matcher (TradeAndLiqOps.lean `handleTradeWithMatcher` :688-705, `prepMatcherOffersLoop`
 *  :560-585): [tag=2, k, pad6, lpCapital@8, slot@16, seq@24, k x 48 B offers at 32+48i]; an offer is
 *  [mode@0, takerIsLong@1, flags@2, marketId@8, maxQty@16, limitPrice@24, markPrice@32, band@40]. */
export const ReqOff = { tag: 0, k: 1, lpCapital: 8, slot: 16, seq: 24, offersBase: 32, offerStride: 48 } as const;
export const OfferOff = { mode: 0, takerIsLong: 1, flags: 2, marketId: 8, maxQty: 16, limitPrice: 24, markPrice: 32 } as const;

/** Core Op 11 trade modes (TradeAndLiqOps.lean handleTrade :148-176, Kernels.lean tradeCore / tradeNettedCore): 0 open (long buys),
 *  1 bilateral close (long sells), 2 long->long hand-off (pflL sells to pflS), 3 short->short hand-off (pflL buys, handing its
 *  short to pflS), 4 netted (pflL = buyer, pflS = seller; the Core splits it into close + hand-off + open). */
export const TRADE_MODE = { OPEN: 0, CLOSE: 1, HANDOFF_LONG: 2, HANDOFF_SHORT: 3, NETTED: 4 } as const;
/** Does the owner of pflL (Core Op 11 account 2/3) BUY in this mode? */
export const pflLBuys = (mode: number): boolean => mode === TRADE_MODE.OPEN || mode === TRADE_MODE.HANDOFF_SHORT || mode === TRADE_MODE.NETTED;
export const SIDE = { FLAT: 0, LONG: 1, SHORT: 2 } as const;

/** PercolatorVault receipt (152 B): owner @40, shares @72 (percolator-vault.ts PvRecOff :102). Bytes 4..7 hold the AMM-exit arm
 *  epoch of a queued request on the newer vault, so the magic is the u32 at 0, never word 0 as u64. */
export const PvRecOff = { magic: 0, vault: 8, owner: 40, shares: 72, pendingWithdrawShares: 88 } as const;
/** Vault account; `ammExitEpoch` and `armedPendingShares` exist only in the 320 B layout. */
export const PvOff = { magic: 0, dex: 40, totalShares: 152, totalPendingShares: 296, ammExitEpoch: 304, armedPendingShares: 312 } as const;
/** RewardCfg; `marketId` exists only in the 408 B layout. */
export const RewOff = { magic: 0, dex: 40, marketId: 400 } as const;

const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
/** base58 of a 32-byte key (no web3.js: keeps this module dependency-free and usable on raw account bytes). */
export function keyAt(b: Uint8Array, off: number): string {
  const bytes = b.subarray(off, off + 32);
  let zeros = 0;
  while (zeros < bytes.length && bytes[zeros] === 0) zeros++;
  const digits: number[] = [];
  for (let i = zeros; i < bytes.length; i++) {
    let carry = bytes[i];
    for (let j = 0; j < digits.length; j++) {
      carry += digits[j] << 8;
      digits[j] = carry % 58;
      carry = (carry / 58) | 0;
    }
    while (carry > 0) {
      digits.push(carry % 58);
      carry = (carry / 58) | 0;
    }
  }
  let out = "1".repeat(zeros);
  for (let i = digits.length - 1; i >= 0; i--) out += B58[digits[i]];
  return out;
}

export const u8 = (b: Uint8Array, o: number): number => b[o];
export const u16 = (b: Uint8Array, o: number): number => b[o] | (b[o + 1] << 8);
export const u32 = (b: Uint8Array, o: number): number => (b[o] | (b[o + 1] << 8) | (b[o + 2] << 16) | (b[o + 3] << 24)) >>> 0;
export function u64(b: Uint8Array, o: number): bigint {
  return BigInt(u32(b, o)) | (BigInt(u32(b, o + 4)) << 32n);
}

export interface LegView {
  slot: number;
  side: number;
  marketId: bigint;
  market: string;
  rawBasis: bigint;
}
export interface PortfolioView {
  owner: string;
  dex: string;
  capital: bigint;
  totalLockedMm: bigint;
  matcherCtx: string;
  /** active leg slots only */
  legs: LegView[];
}
export interface MarketView {
  marketId: bigint;
  dex: string;
  oracleAuth: string;
  status: number;
  /** slot StartWindDown set (0 while the market was never wound down) */
  windDownSlot: bigint;
  markPrice: bigint;
  imBps: bigint;
  mmBps: bigint;
  liqFeeBps: bigint;
  tradeFeeBps: bigint;
  rewardAccrued: bigint;
}

const hasMagic = (b: Uint8Array | null | undefined, magic: number, size: number): b is Uint8Array =>
  !!b && b.length === size && u32(b, 0) === magic;

/** Strict (magic + exact size) readers; null when the bytes are not that account type. */
export function readPortfolio(b: Uint8Array | null | undefined): PortfolioView | null {
  if (!hasMagic(b, MAGIC.PORTFOLIO, PORTFOLIO_SIZE)) return null;
  const legs: LegView[] = [];
  for (let i = 0; i < MAX_LEGS; i++) {
    const base = PflOff.headerSize + i * PflOff.legStride;
    if (u8(b, base + LegOff.active) === 0) continue;
    legs.push({
      slot: i,
      side: u8(b, base + LegOff.side),
      marketId: u64(b, base + LegOff.marketId),
      market: keyAt(b, base + LegOff.market),
      rawBasis: u64(b, base + LegOff.rawBasis),
    });
  }
  return {
    owner: keyAt(b, PflOff.owner),
    dex: keyAt(b, PflOff.dex),
    capital: u64(b, PflOff.capital),
    totalLockedMm: u64(b, PflOff.totalLockedMm),
    matcherCtx: keyAt(b, PflOff.matcherCtx),
    legs,
  };
}

export function readMarket(b: Uint8Array | null | undefined): MarketView | null {
  if (!hasMagic(b, MAGIC.MARKET, MARKET_SIZE)) return null;
  return {
    marketId: u64(b, MktOff.marketId),
    dex: keyAt(b, MktOff.dex),
    oracleAuth: keyAt(b, MktOff.oracleAuth),
    status: u8(b, MktOff.status),
    windDownSlot: u64(b, MktOff.windDownSlot),
    markPrice: u64(b, MktOff.markPrice),
    imBps: u64(b, MktOff.imBps),
    mmBps: u64(b, MktOff.mmBps),
    liqFeeBps: u64(b, MktOff.liqFeeBps),
    tradeFeeBps: u64(b, MktOff.tradeFeeBps),
    rewardAccrued: u64(b, MktOff.rewardAccrued),
  };
}

export interface CtxQuotes {
  seq: bigint;
  /** quote slot i = what the matcher returned for leg i of the CPI that wrote this ctx */
  quotes: { execPrice: bigint; fillQty: bigint }[];
}
/** Matcher ctx (any matcher: the Core only requires `MRET` magic, status 0 and the echoed seq). `legs` = how many slots to read. */
export function readCtxQuotes(b: Uint8Array | null | undefined, legs: number): CtxQuotes | null {
  if (!b || b.length < CtxOff.quotesBase + CtxOff.quoteStride * legs || u32(b, CtxOff.magic) !== MAGIC.MRET || u32(b, CtxOff.status) !== 0) return null;
  const quotes: CtxQuotes["quotes"] = [];
  for (let i = 0; i < legs; i++) {
    const o = CtxOff.quotesBase + i * CtxOff.quoteStride;
    quotes.push({ execPrice: u64(b, o), fillQty: u64(b, o + 8) });
  }
  return { seq: u64(b, CtxOff.seq), quotes };
}

export const dexTotalRewards = (b: Uint8Array | null | undefined): bigint | null => (hasMagic(b, MAGIC.DEX, DEX_SIZE) ? u64(b, DexOff.totalRewards) : null);
export const dexNextMarketId = (b: Uint8Array | null | undefined): bigint | null => (hasMagic(b, MAGIC.DEX, DEX_SIZE) ? u64(b, DexOff.nextMarketId) : null);

/** Vault account of either size; fields the 304 B layout lacks read as 0. */
export function readPvVault(b: Uint8Array | null | undefined): { dex: string; totalShares: bigint; totalPendingShares: bigint; ammExitEpoch: bigint; armedPendingShares: bigint } | null {
  if (!b || !PV_VAULT_SIZES.includes(b.length) || u32(b, PvOff.magic) !== MAGIC.PVAULT) return null;
  const grown = (o: number) => (b.length >= o + 8 ? u64(b, o) : 0n);
  return { dex: keyAt(b, PvOff.dex), totalShares: u64(b, PvOff.totalShares), totalPendingShares: u64(b, PvOff.totalPendingShares), ammExitEpoch: grown(PvOff.ammExitEpoch), armedPendingShares: grown(PvOff.armedPendingShares) };
}
/** RewardCfg of either size; `marketId` reads as 0 from the 400 B layout. */
export function readRewardCfg(b: Uint8Array | null | undefined): { dex: string; marketId: bigint } | null {
  if (!b || !REWARD_CFG_SIZES.includes(b.length) || u32(b, RewOff.magic) !== MAGIC.REWARD) return null;
  return { dex: keyAt(b, RewOff.dex), marketId: b.length >= RewOff.marketId + 8 ? u64(b, RewOff.marketId) : 0n };
}

/** PercolatorVault receipt shares (u64 @72) and owner; null when the bytes are not a receipt. */
export function readPvReceipt(b: Uint8Array | null | undefined): { vault: string; owner: string; shares: bigint; pendingWithdrawShares: bigint } | null {
  if (!hasMagic(b, MAGIC.PVREC, PV_RECEIPT_SIZE)) return null;
  return { vault: keyAt(b, PvRecOff.vault), owner: keyAt(b, PvRecOff.owner), shares: u64(b, PvRecOff.shares), pendingWithdrawShares: u64(b, PvRecOff.pendingWithdrawShares) };
}

// ---------------------------------------------------------------------------------------------------------------- rewrite-v1
/**
 * The rewritten Core (percolator-lean `rw/devnet-core`: `Percolator/Records.lean`, `Layout.lean`), manifest `coreRules: "rewrite-v1"`.
 * Every size and offset moved; the magics are the same. Op numbers are the old ones plus 15 Takeover and 26 CloseMarket.
 */
/** Core instructions that can change a portfolio's open size; a refresh, deposit, withdraw or matcher bind cannot. A close is attributed to one call only when none of these (besides it) names the portfolio. */
export const POSITION_CHANGING_OPS: ReadonlySet<number> = new Set([11, 12, 13, 15, 17, 23]);
export const RW_CORE_OP = { ...CORE_OP, Takeover: 15, CloseMarket: 26 } as const;
/** the insurance module of the rewrite adds the buffer pool (7 InitBufferPool, 8 WithdrawBuffer) */
export const RW_INS_OP = { ...INS_OP, InitBufferPool: 7, WithdrawBuffer: 8 } as const;
export const RW_DEX_SIZE = 80;
export const RW_MARKET_SIZE = 424;
export const RW_PORTFOLIO_SIZE = 904;
export const RwDexOff = { magic: 0, vaultBump: 4, decimals: 5, allowFreeze: 6, quoteMint: 8, vaultPda: 40, nextMarketId: 72 } as const;
export const RwMktOff = {
  magic: 0, status: 4, marketId: 8, dex: 16, oracleAuth: 48, imBps: 208, mmBps: 216, liqFeeBps: 224, tradeFeeBps: 232, markPrice: 280, lastOracleSlot: 288, rewardAccrued: 400,
} as const;
/** header 136 B + 8 positions of 96 B */
export const RwPflOff = { magic: 0, dex: 8, owner: 40, matcherCtx: 72, capital: 104, totalLockedMm: 112, headerSize: 136, legStride: 96 } as const;
export const RwLegOff = { active: 0, side: 1, marketId: 8, market: 16, rawBasis: 48, entryK: 56, posPnl: 64, lockedMm: 88 } as const;
/** What Core sends a matcher (`MatcherRequest.lean`): head `[2, count, 0x6, number u64]`, then `count` rows of 48 B for the TRADED markets, in market order. */
export const RwReqOff = { tag: 0, count: 1, number: 8, rowsBase: 16, rowStride: 48 } as const;
export const RwReqRow = { takerBuys: 0, marketId: 8, qty: 16, mark: 24 } as const;

export function readRwPortfolio(b: Uint8Array | null | undefined): PortfolioView | null {
  if (!hasMagic(b, MAGIC.PORTFOLIO, RW_PORTFOLIO_SIZE)) return null;
  const legs: LegView[] = [];
  for (let i = 0; i < MAX_LEGS; i++) {
    const base = RwPflOff.headerSize + i * RwPflOff.legStride;
    if (u8(b, base + RwLegOff.active) === 0) continue;
    legs.push({ slot: i, side: u8(b, base + RwLegOff.side), marketId: u64(b, base + RwLegOff.marketId), market: keyAt(b, base + RwLegOff.market), rawBasis: u64(b, base + RwLegOff.rawBasis) });
  }
  return { owner: keyAt(b, RwPflOff.owner), dex: keyAt(b, RwPflOff.dex), capital: u64(b, RwPflOff.capital), totalLockedMm: u64(b, RwPflOff.totalLockedMm), matcherCtx: keyAt(b, RwPflOff.matcherCtx), legs };
}

export function readRwMarket(b: Uint8Array | null | undefined): MarketView | null {
  if (!hasMagic(b, MAGIC.MARKET, RW_MARKET_SIZE)) return null;
  return {
    marketId: u64(b, RwMktOff.marketId),
    dex: keyAt(b, RwMktOff.dex),
    oracleAuth: keyAt(b, RwMktOff.oracleAuth),
    status: u8(b, RwMktOff.status),
    windDownSlot: 0n, // the rewrite has no such field
    markPrice: u64(b, RwMktOff.markPrice),
    imBps: u64(b, RwMktOff.imBps),
    mmBps: u64(b, RwMktOff.mmBps),
    liqFeeBps: u64(b, RwMktOff.liqFeeBps),
    tradeFeeBps: u64(b, RwMktOff.tradeFeeBps),
    rewardAccrued: u64(b, RwMktOff.rewardAccrued),
  };
}

/** the account readers of a rules value */
export const readersOf = (coreRules: string | undefined) =>
  coreRules === "rewrite-v1" ? { readMarket: readRwMarket, readPortfolio: readRwPortfolio } : { readMarket, readPortfolio };
