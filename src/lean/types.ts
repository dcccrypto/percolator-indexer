/**
 * Types of the Lean decoder (src/lean/decode.ts). Pure data: nothing here talks to a database or an RPC.
 */
import type { IndexerTradeRow } from "../db/insertTradeRow.js";
import type { IndexerMarketRow } from "../db/insertMarketRow.js";
import type { LpVaultEvent } from "../lpVault/decoder.js";
import type { SeatOwner } from "./seats.js";

/** One instruction (top-level or CPI) in the shape the decoder needs. */
export interface LeanIx {
  programId: string;
  accounts: string[];
  data: Uint8Array;
  /** 1 = top level, 2 = CPI from a top-level ix, ...; null when the source did not say. */
  stackHeight: number | null;
  /** jsonParsed instructions of the system / SPL token programs carry `parsed` instead of `data` (e.g. a token `transfer`) */
  parsed?: { type: string; info: Record<string, unknown> };
}
export interface LeanTopIx extends LeanIx {
  /** every instruction executed beneath this one, in execution order */
  inner: LeanIx[];
}

/** Token-account balance change of one transaction (from `meta.pre/postTokenBalances`, keyed by token ACCOUNT address). */
export interface TokenDelta {
  mint: string;
  owner: string | null;
  pre: bigint;
  post: bigint;
}

export interface LeanTx {
  signature: string;
  slot: number;
  blockTime: number | null;
  failed: boolean;
  /** first account key (the fee payer) */
  feePayer: string | null;
  signers: string[];
  instructions: LeanTopIx[];
  tokenDeltas: Map<string, TokenDelta>;
  /** `meta.logMessages` (null when the source carried none): only the companion modules' sol_log_64_ events are read from them */
  logs: string[] | null;
}

/** Account bytes before and after the transaction. `undefined`/`null` = not available (never guessed). */
export interface AccountSnap {
  pre?: Uint8Array | null;
  post?: Uint8Array | null;
}
export type StateReader = (pubkey: string) => AccountSnap | undefined;

/** Program ids the decoder attributes instructions to (configuration, never read from the transaction). */
export interface LeanPrograms {
  core: ReadonlySet<string>;
  vault?: ReadonlySet<string>;
  insurance?: ReadonlySet<string>;
  reward?: ReadonlySet<string>;
  /** RiskController v8 / LongTailVault v6: their sol_log_64_ tag tables overlap, so each is keyed by the emitting program */
  riskController?: ReadonlySet<string>;
  longTailVault?: ReadonlySet<string>;
  /** Launcher v10 (journey slice): creates and activates markets through Core CreateMarket */
  launcher?: ReadonlySet<string>;
  /** FeedRelay v3: its crank CPIs Core UpdateOracle (price + funding carry) */
  feedRelay?: ReadonlySet<string>;
  /** from this slot on the FeedRelay and Core count funding in K units (10,000 per price unit; percolator-lean #406). Unset = price units */
  relayKUnitsFromSlot?: number;
  /** rewrite-v1: the PropAMM matcher program, whose answer can be recomputed from the request (propAmm.ts) */
  propAmm?: ReadonlySet<string>;
  /** "rewrite-v1" = the rewritten Core (other account layouts, instruction data and account lists). Unset = the Core before it. */
  coreRules?: "rewrite-v1";
  /**
   * The stack's Dex account. When set, a Core instruction is decoded only if its own dex account (the position its ABI uses) is this
   * key, so a transaction on another Dex of the same Core program that merely lists this one as an extra account records nothing.
   * Unset (the `--programs` CLI file without a dex, unit tests) = no scoping.
   */
  dex?: string;
}

/** Everything the Lean programs do that is not a fill or a market row. Table: `lean_events` (migration 20261214160000). */
export type LeanEventKind =
  | "dex_init"
  | "market_created"
  | "market_winddown"
  | "market_resolved"
  | "portfolio_open"
  | "account_close"
  | "collateral_deposit"
  | "collateral_withdraw"
  | "insurance_deposit"
  | "insurance_withdraw"
  | "buffer_deposit"
  | "buffer_withdraw"
  | "reward_claim"
  | "matcher_bound"
  | "fill"
  | "liquidation"
  | "dead_leg_cleared"
  | "resolved_claim"
  | "vault_init"
  | "ins_module_event"
  | "reward_module_event"
  | "vault_module_event"
  | "unknown_instruction"
  | "risk_controller_event"
  | "long_tail_vault_event"
  | "unresolved_fill"
  | "rc_drain"
  | "rc_split"
  | "rc_topup"
  | "launcher_event"
  | "market_activated"
  | "market_unverified"
  | "relay_halt"
  | "relay_register"
  | "relay_retire"
  | "relay_hold_not_active"
  | "relay_crank";

export interface LeanEventRow {
  signature: string;
  /** top-level instruction index; -1 for an event read from the logs */
  ix_index: number;
  /** -1 = top-level, else the position inside the inner-instruction group (or the log line index when ix_index = -1) */
  inner_index: number;
  kind: LeanEventKind;
  /** the Market account (what `trades.slab_address` holds), when the event is about one market */
  slab_address: string | null;
  actor: string | null;
  subject: string | null;
  /** exact atoms/units as a decimal string, when the event has one amount */
  amount: string | null;
  detail: Record<string, unknown>;
  slot: number;
  block_time: string | null;
}

/** Something the decoder was asked to explain but could not prove. Never turned into a guessed row. */
export interface LeanUnresolved {
  ixIndex: number;
  innerIndex: number;
  op: string;
  reason: string;
  /** true = the row WAS written and only one field (the fee) is a documented 0; false = no row was written for this instruction, or (`unknown` = size) one without a size */
  rowWritten: boolean;
  /** a close by Core Op 12 / 15: "size" = it has its row, without a size; "row" = it has none. It is no trade, so no volume is missing by it */
  unknown?: string[];
  /** the size that this reading (or an earlier one) proves for the close that has no row yet, and the row's number: kept with what is told, for the reading that knows the wallet */
  proven?: { leg_index: number; size: string };
  /** what the unproven instruction may have moved (rewrite-v1; older rules read it from the account positions) */
  scope?: { slab: string | null; portfolios: string[] };
  /** a matcher trade that needs the matcher's account: the ingest may read it (see ingest.ts) */
  matcher?: { ctx: string; program: string; request: Uint8Array };
  /** a RiskController FastFill whose seat's wallet is not known: the ingest may read the seat account (see ingest.ts) */
  seat?: { address: string; rcProgram: string };
}

/** An instruction the decoder looked at and deliberately produces no row for. */
export interface LeanIgnored {
  ixIndex: number;
  innerIndex: number;
  program: "core" | "vault" | "relay";
  op: number;
  name: string;
}

export interface LeanMarketCreate {
  row: IndexerMarketRow;
  /** the fee payer of the creation tx (the Lean CreateMarket reads no signer: `deployer` is ASSUMED to be the payer) */
  marketId: string | null;
}

/** A Launcher v10 listing decision: a market is created "unverified" (LaunchMarket) and listed only by Activate; Unverify[/Mark] takes it
 *  back. `slab_address` is null when the instruction names only the Launcher MarketRecord (Op 7). */
export interface LeanMarketStatusChange {
  slab_address: string | null;
  record: string | null;
  status: "active" | "unverified";
  signature: string;
  slot: number;
  /** "log" = the Launcher's own EVT_ACTIVATE / EVT_UNVERIFY was in the transaction logs; "ix" = instruction only (no logs available) */
  evidence: "log" | "ix";
}

/** What the decoder cannot read from one transaction and a caller that has recorded the earlier ones can answer (the local store does, from its own rows).
 *  Every answer is a lookup of RECORDED rows: `null` = not known, and the decoder then writes no trade row (never a guess). */
export interface PositionContext {
  /**
   * Who owns a Core portfolio at `slot`, from the `portfolio_open` events up to it: the address can be closed and opened again by somebody else.
   * null = the history is not known complete, or its openings name nobody or more than one owner.
   */
  ownerOfPortfolio(portfolio: string, slot: number): string | null;
  /** the size of a Core Op 12 close as an earlier reading of the same transaction proved it (the log can be missing or cut in a later one), or null */
  closeSize?(signature: string, legIndex: number, slab: string): string | null;
  /** the units that the Core logged for a dead-leg clear, as an earlier reading of the same transaction saw them, or null */
  clearedUnits?(signature: string, portfolio: string, slab: string): string | null;
  /** slot of a recorded StartWindDown of this market, or null (the first one: the market stays wound down) */
  windDownSlot(slab: string): number | null;
  /**
   * Signed net size (long +, short -) of ONE portfolio on the market, from the `fill` events this store recorded for it strictly before `at`
   * (their trade rows give the side and size). null = the size cannot be established with certainty: the history is not known complete,
   * a recorded liquidation of the market (its ADL cuts every leg on the other side) / unresolved fill touches the portfolio or the market, an RC Split / Drain moved it, the portfolio was the short or LP side of a fill that has no row of its own,
   * or another event of it sits in the same slot. The decoder then writes no row.
   */
  netPosition(portfolio: string, slab: string, at: { slot: number; signature: string }): bigint | null;
  /** the market a Launcher record was made for (from the `market_created` event that names it), or null: a plain Unverify names only the record */
  marketOfLauncherRecord?(record: string): string | null;
  /**
   * True when this store recorded the account as the stack's own (a market from its `market_created`, a portfolio from its `portfolio_open`;
   * both are written only for the stack's dex). Used for the Core ops that carry no dex account (UpdateOracle, StartWindDown, CloseAccount,
   * SetPortfolioMatcher). Absent = nothing is known, such an op is accepted only on same-transaction or account-state evidence.
   */
  ownsAccount?(account: string): boolean;
}

/** The wallet of a RiskController seat, from what was recorded or read earlier; null = not known. The decoder checks every answer against the seat's address (seats.ts). */
export type SeatLookup = (seat: string) => string | null;

export interface LeanDecoded {
  signature: string;
  trades: IndexerTradeRow[];
  markets: LeanMarketCreate[];
  marketStatus: LeanMarketStatusChange[];
  events: LeanEventRow[];
  lpVaultEvents: LpVaultEvent[];
  /** seats whose wallet this transaction names, or one of its fills needed (each proven by its address): the recorder keeps them for later fills */
  seats: SeatOwner[];
  unresolved: LeanUnresolved[];
  ignored: LeanIgnored[];
  /** instructions skipped because they belong to another Dex than `programs.dex` (a count, not rows: the ingest counts the transaction once) */
  foreignDex: number;
  /** the part of `foreignDex` that is NOT proven foreign: the account's ownership could not be established (no state, no same-transaction evidence, not in the store). Retry / audit these. */
  ownerUnknown: Array<{ ixIndex: number; innerIndex: number; program: string; op: number; account: string | null }>;
}
