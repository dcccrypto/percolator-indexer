/**
 * Differential: indexer LP-vault position (src/lpVault/position.ts fold -> store.ts computePositionRow,
 * the row the portfolio Earn card reads) vs the SDK's LP share math (@percolatorct/sdk
 * `lpSharesForDepositP2b` / `lpAtomsForRedemptionP2b`, the numbers a withdraw is quoted on),
 * both checked against a BigInt port of the program's deposit/redeem math.
 *
 * Program sources (percolator-prog feat/v22-rc23-2026-10-22 @ a901ab01, engine pin
 * ENGINE_CI_SIBLING 3523d223 from ci/deployed-refs.env):
 *  - deposit pro-rata:  engine src/v16.rs:35647-35662 `lp_shares_for_deposit`:
 *      total_shares == 0 -> amount (1:1); nav == 0 -> InvalidConfig;
 *      floor(amount * total_shares / nav), 0 -> LpVaultZeroSharesMinted.
 *    called from prog src/v16_program.rs:34873 (non-bound); amount == 0 refused at :34546.
 *  - non-bound price-collapse gate: prog src/v16_program.rs:34785-34791 refuses a deposit when
 *    `nav * LP_VAULT_MAX_PRICE_COLLAPSE (1_000, :1168) < total_lp_shares_outstanding` (S != 0).
 *  - genesis dead-share floor: prog src/v16_program.rs:34896-34901: when the registry's
 *    outstanding count is 0 the depositor is MINTED `shares - LP_VAULT_MINIMUM_LIQUIDITY`
 *    (1_000, :1144; refused if that is 0), while :34954 still adds the FULL `shares` to
 *    `registry.total_lp_shares_outstanding`.
 *  - redeem: engine src/v16.rs:35671-35683 `lp_atoms_for_redemption`:
 *      total_shares == 0 -> InvalidConfig; shares > total -> CounterUnderflow;
 *      floor(shares * nav / total_shares)   ("Round DOWN — the vault keeps any dust").
 *    called from prog src/v16_program.rs:36150-36154 with `registry.total_lp_shares_outstanding`;
 *    bound vaults use the same floor on the senior value, prog src/vault_lp_v18.rs:140-149
 *    `senior_atoms_for_redemption` via v16_program.rs:36030. A 0-atom payout is refused
 *    (v16_program.rs:36467-36468), the payout must fit u64 (:36485), the escrowed shares are
 *    burned and the registry count drops by exactly `shares` (:36613-36616).
 *
 * The app (percolator-launch feat/v22-app app/lib/lp-earned.ts) prices the indexed claim as
 * `value = claim * vaultTotalAtoms / lpSupply` (floor) with lpSupply = the registry's shares,
 * and `earned = value - cost_basis_atoms + realized_pnl_atoms`. This file checks, on identical
 * (shares, supply, NAV, deposits, withdrawals) inputs, that what the indexer row makes the LP
 * see equals what the SDK/program pays at withdraw, to the atom, with the rounding direction.
 *
 * What can actually differ: the indexer row stores no value, only lp_shares / pending /
 * cost_basis / realized / totals, folded from the MintTo / Burn / Transfer amounts. The value
 * comparison therefore reduces to (a) the row's lp_shares == the chain claim and (b) the SDK
 * quote == the program payout on that claim; the earned comparison reduces to
 * realized - basis == sum(out) - sum(in). cost_basis_atoms itself is pinned against an
 * independent average-cost reference (floor removal, full exit clears it), since the Earned
 * tooltip shows it separately.
 *
 * Simplification: one NAV per state. The program prices deposits on the ENTRY NAV plus
 * harvestable fees (v16_program.rs:34751, :34775-34778) and redemptions on the EXIT NAV
 * (:36125); the SDK takes whichever NAV the caller passes, so a single N stands for "the NAV
 * the operation prices on". Entry-vs-exit NAV is SDK/app input selection, not indexer math.
 */
import { describe, it, expect } from "vitest";
import { lpAtomsForRedemptionP2b, lpSharesForDepositP2b } from "@percolatorct/sdk";
import { computePositionRow, type PositionRow, type StoredEvent } from "../../src/lpVault/store.js";

const U64_MAX = (1n << 64n) - 1n;
const MIN_LIQ = 1_000n; // LP_VAULT_MINIMUM_LIQUIDITY, prog src/v16_program.rs:1144
const MAX_PRICE_COLLAPSE = 1_000n; // LP_VAULT_MAX_PRICE_COLLAPSE, prog src/v16_program.rs:1168

// ---------------------------------------------------------------------------
// Program port (see header for file:line).
// ---------------------------------------------------------------------------
type Refusal = { refused: string };
const isRefusal = (x: unknown): x is Refusal => typeof x === "object" && x !== null && "refused" in x;

/** handle_deposit_to_lp_vault (non-bound): pro-rata shares, then the genesis floor. */
function progDeposit(amount: bigint, S: bigint, N: bigint): { shares: bigint; minted: bigint } | Refusal {
  if (amount === 0n) return { refused: "LpVaultZeroAmount" };
  if (amount > U64_MAX) return { refused: "amount_to_u64" };
  let shares: bigint;
  if (S === 0n) shares = amount;
  else if (N * MAX_PRICE_COLLAPSE < S) return { refused: "LpVaultTargetPotImpaired" };
  else if (N === 0n) return { refused: "InvalidConfig" };
  else shares = (amount * S) / N;
  if (shares === 0n) return { refused: "LpVaultZeroSharesMinted" };
  const minted = S === 0n ? shares - MIN_LIQ : shares;
  if (minted <= 0n) return { refused: "LpVaultDepositBelowMinimumLiquidity" };
  if (minted > U64_MAX) return { refused: "EngineArithmeticOverflow(shares_u64)" };
  return { shares, minted };
}

/** handle_execute_redemption (non-bound) payout. */
function progRedeem(shares: bigint, S: bigint, N: bigint): bigint | Refusal {
  if (S === 0n) return { refused: "InvalidConfig" };
  if (shares > S) return { refused: "CounterUnderflow" };
  const atoms = (shares * N) / S;
  if (atoms === 0n) return { refused: "LpVaultZeroAmount" };
  if (atoms > U64_MAX) return { refused: "amount_to_u64" };
  return atoms;
}

/** app/lib/lp-earned.ts computeExactLpEarned value line, on the indexer row. */
function appValue(row: PositionRow, S: bigint, N: bigint): bigint | null {
  if (!row.basis_known || S <= 0n) return null;
  return (BigInt(row.lp_shares) * N) / S;
}

// ---------------------------------------------------------------------------
// Vault model: one tracked user, everyone else aggregated. All amounts come from the
// SDK functions (asserted equal to the program port at every call).
// ---------------------------------------------------------------------------
interface Counters {
  steps: number;
  deposits: number;
  genesisDeposits: number;
  refusedDeposits: number;
  redeems: number;
  partialRedeems: number;
  refusedRedeems: number;
  valueChecks: number;
  claimValueChecks: number; // value checks with claim > 0
  roundingBoundaryChecks: number; // claim*N % S != 0
  oneShareChecks: number;
  u64Checks: number;
  zeroSupplyChecks: number;
  sdkDustZero: number; // SDK quotes 0 atoms where the program refuses (no burn, no payout)
}

interface Mismatch {
  scenario: string;
  step: number;
  what: string;
  indexer: string;
  sdk: string;
  program: string;
}

class Vault {
  S: bigint; // registry.total_lp_shares_outstanding
  N: bigint; // NAV atoms the redeem prices on
  dead: bigint; // genesis floor, never redeemable
  held = 0n; // user's wallet LP
  escrow = 0n; // user's pending redemption
  sumIn = 0n;
  sumOut = 0n;
  // Independent average-cost reference (the spec in position.ts's header): basis grows by the
  // deposit, an execute removes floor(basis * burned / claim), a full exit removes all of it.
  refBasis = 0n;
  refRealized = 0n;
  events: StoredEvent[] = [];
  private n = 0;

  constructor(S: bigint, N: bigint, readonly name: string, readonly c: Counters, readonly mm: Mismatch[]) {
    this.S = S;
    this.N = N;
    this.dead = S === 0n ? 0n : S < MIN_LIQ ? S : MIN_LIQ;
  }

  private push(kind: StoredEvent["kind"], collateral: bigint, lp: bigint): void {
    this.n += 1;
    this.events.push({
      kind, slot: this.n * 2, signature: `s${String(this.n).padStart(6, "0")}`, ixIndex: 0,
      collateralAtoms: collateral, lpAmount: lp, marketSlab: "slab", lpMint: "mint",
    });
  }

  private mismatch(what: string, indexer: unknown, sdk: unknown, program: unknown): void {
    this.mm.push({ scenario: this.name, step: this.c.steps, what, indexer: String(indexer), sdk: String(sdk), program: String(program) });
  }

  /** Deposit by the user (mine=true) or another LP. Returns false when the program refuses. */
  deposit(amount: bigint, mine: boolean): boolean {
    const genesis = this.S === 0n;
    const sdk = lpSharesForDepositP2b(amount, this.S, this.N);
    const prog = progDeposit(amount, this.S, this.N);
    // SDK quote == program PRO-RATA shares (before the genesis floor) on every input it accepts.
    if (isRefusal(prog)) {
      // The SDK has no u64 / genesis-floor gates; everything else must refuse on both sides.
      const sdkOnlyGates = prog.refused === "LpVaultDepositBelowMinimumLiquidity" || prog.refused === "LpVaultTargetPotImpaired" || prog.refused.startsWith("EngineArithmeticOverflow") || prog.refused === "amount_to_u64";
      if (!sdkOnlyGates && sdk !== null) this.mismatch("deposit refusal", "-", sdk, prog.refused);
      this.c.refusedDeposits += 1;
      return false;
    }
    if (sdk !== prog.shares) this.mismatch("deposit shares", "-", sdk, prog.shares);
    // Vault token account is u64.
    if (this.N + amount > U64_MAX) { this.c.refusedDeposits += 1; return false; }
    if (mine && this.held + this.escrow + prog.minted > U64_MAX) { this.c.refusedDeposits += 1; return false; }
    // LP mint supply is an SPL u64 (MintTo fails above it); supply = registry shares - dead floor.
    if (this.S - this.dead + prog.minted > U64_MAX) { this.c.refusedDeposits += 1; return false; }
    this.S += prog.shares;
    this.N += amount;
    if (genesis) {
      this.dead = MIN_LIQ;
      this.c.genesisDeposits += 1;
    }
    if (mine) {
      // The indexer reads the MintTo amount (decoder.ts deposit lpAmount), i.e. `minted`.
      this.held += prog.minted;
      this.sumIn += amount;
      this.refBasis += amount;
      this.push("deposit", amount, prog.minted);
    }
    this.c.deposits += 1;
    return true;
  }

  /** Vault P&L (fees, trading): NAV moves, shares do not. Kept inside u64 and >= 0. */
  pnl(delta: bigint): void {
    let n = this.N + delta;
    if (n < 0n) n = 0n;
    if (n > U64_MAX) n = U64_MAX;
    this.N = n;
  }

  request(k: bigint): boolean {
    if (this.escrow !== 0n || k <= 0n || k > this.held) return false;
    this.held -= k;
    this.escrow += k;
    this.push("request_redeem", 0n, k);
    return true;
  }

  cancel(): boolean {
    if (this.escrow === 0n) return false;
    this.push("cancel_redeem", 0n, this.escrow);
    this.held += this.escrow;
    this.escrow = 0n;
    return true;
  }

  /** Execute the user's pending redemption (the whole escrow, as the redemption PDA holds it). */
  execute(): boolean {
    if (this.escrow === 0n) return false;
    const k = this.escrow;
    const claimBefore = this.held + this.escrow;
    const sdk = lpAtomsForRedemptionP2b(k, this.S, this.N);
    const prog = progRedeem(k, this.S, this.N);
    if (isRefusal(prog)) {
      if (prog.refused === "LpVaultZeroAmount" && sdk === 0n) this.c.sdkDustZero += 1;
      else if (prog.refused !== "amount_to_u64" && sdk !== null) this.mismatch("redeem refusal", "-", sdk, prog.refused);
      this.c.refusedRedeems += 1;
      return false;
    }
    if (sdk !== prog) this.mismatch("redeem atoms", "-", sdk, prog);
    // Split exit vs one-shot quote: the vault keeps the dust, so exiting in two steps never
    // pays more than 1 atom less than the whole-claim quote taken before the first step.
    const wholeBefore = (claimBefore * this.N) / this.S;
    const removed = k === claimBefore ? this.refBasis : (this.refBasis * k) / claimBefore;
    this.refBasis -= removed;
    this.refRealized += prog - removed;
    this.S -= k;
    this.N -= prog;
    this.escrow = 0n;
    this.sumOut += prog;
    this.push("execute_redeem", prog, k);
    if (claimBefore !== k) {
      this.c.partialRedeems += 1;
      const restAfter = this.S === 0n ? 0n : ((claimBefore - k) * this.N) / this.S;
      if (prog + restAfter < wholeBefore - 1n) this.mismatch("split exit < quote - 1", "-", wholeBefore, prog + restAfter);
    }
    this.c.redeems += 1;
    return true;
  }

  /** Another LP redeems k of the non-dead, non-user shares. */
  otherRedeem(k: bigint): boolean {
    const others = this.S - this.dead - this.held - this.escrow;
    if (k <= 0n || k > others) return false;
    const prog = progRedeem(k, this.S, this.N);
    const sdk = lpAtomsForRedemptionP2b(k, this.S, this.N);
    if (isRefusal(prog)) {
      if (prog.refused === "LpVaultZeroAmount" && sdk === 0n) this.c.sdkDustZero += 1;
      else if (prog.refused !== "amount_to_u64" && sdk !== null) this.mismatch("redeem refusal (other)", "-", sdk, prog.refused);
      return false;
    }
    if (sdk !== prog) this.mismatch("redeem atoms (other)", "-", sdk, prog);
    this.S -= k;
    this.N -= prog;
    return true;
  }

  /** Compare the indexer row against SDK/program at the current state. */
  check(): void {
    this.c.steps += 1;
    const claim = this.held + this.escrow;
    const row = computePositionRow("devnet", "reg", "user", this.events, null, {
      marketSlab: "slab",
      reconcile: { onchainShares: claim, contextSlot: this.events.length * 2 + 1 },
    });
    // Shares and escrow the LP sees == the chain/SDK model.
    if (BigInt(row.lp_shares) !== claim) this.mismatch("lp_shares", row.lp_shares, claim, claim);
    if (BigInt(row.pending_redeem_shares) !== this.escrow) this.mismatch("pending", row.pending_redeem_shares, this.escrow, this.escrow);
    if (!row.basis_known) this.mismatch("basis_known", row.basis_known, true, true);
    if (BigInt(row.total_deposited_atoms) !== this.sumIn) this.mismatch("total_deposited", row.total_deposited_atoms, this.sumIn, this.sumIn);
    if (BigInt(row.total_redeemed_atoms) !== this.sumOut) this.mismatch("total_redeemed", row.total_redeemed_atoms, this.sumOut, this.sumOut);
    const basis = BigInt(row.cost_basis_atoms);
    const realized = BigInt(row.realized_pnl_atoms);
    if (basis < 0n || basis > this.sumIn) this.mismatch("basis range", basis, `0..${this.sumIn}`, "-");
    // Basis rounding cancels in earned: realized - basis must equal sum(out) - sum(in) exactly.
    if (realized - basis !== this.sumOut - this.sumIn) this.mismatch("realized - basis", realized - basis, this.sumOut - this.sumIn, "-");
    if (claim === 0n && basis !== 0n) this.mismatch("basis residue on exit", basis, 0n, 0n);
    if (basis !== this.refBasis) this.mismatch("cost_basis vs average-cost reference", basis, this.refBasis, "-");
    if (realized !== this.refRealized) this.mismatch("realized vs average-cost reference", realized, this.refRealized, "-");

    if (this.S === 0n) {
      this.c.zeroSupplyChecks += 1;
      // No supply: nothing to price; both sides refuse.
      if (lpAtomsForRedemptionP2b(claim, this.S, this.N) !== null) this.mismatch("0-supply quote", "-", "non-null", "InvalidConfig");
      if (appValue(row, this.S, this.N) !== null) this.mismatch("0-supply value", "non-null", "null", "InvalidConfig");
      return;
    }
    // Value shown (indexer row priced as the app does) vs what a full withdraw pays now.
    const shown = appValue(row, this.S, this.N)!;
    const sdkPay = lpAtomsForRedemptionP2b(claim, this.S, this.N);
    const progPay = progRedeem(claim, this.S, this.N);
    const progAtoms = isRefusal(progPay) ? (claim * this.N) / this.S : progPay; // 0-atom refusal: user gets 0
    this.c.valueChecks += 1;
    if (sdkPay !== shown) this.mismatch(`value shown vs withdraw (${shown > (sdkPay ?? 0n) ? "user sees MORE" : "user sees LESS"})`, shown, sdkPay, progAtoms);
    if (progAtoms !== shown) this.mismatch("value shown vs program payout", shown, sdkPay, progAtoms);
    // Earned shown == net of exiting fully now.
    const earnedShown = shown - basis + realized;
    if (earnedShown !== progAtoms + this.sumOut - this.sumIn) this.mismatch("earned", earnedShown, progAtoms + this.sumOut - this.sumIn, "-");
    if (claim === 0n) return; // boundary counters only count states that value a real claim
    this.c.claimValueChecks += 1;
    if ((claim * this.N) % this.S !== 0n) this.c.roundingBoundaryChecks += 1;
    if (claim === 1n) this.c.oneShareChecks += 1;
    if (this.S >= U64_MAX - MIN_LIQ * 2n || this.N >= U64_MAX - MIN_LIQ * 2n || claim >= U64_MAX - MIN_LIQ * 2n) this.c.u64Checks += 1;
  }
}

// ---------------------------------------------------------------------------
// Seeded grid.
// ---------------------------------------------------------------------------
function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const SUPPLIES = [0n, 1n, 2n, 3n, 7n, 1_000n, 1_001n, 999_983n, 1_000_000n, 10n ** 12n + 1n, 2n ** 53n + 1n, U64_MAX / 2n, U64_MAX - 1n, U64_MAX];
const NAVS = [0n, 1n, 2n, 10n, 1_000n, 999_979n, 1_000_003n, 10n ** 12n - 7n, 2n ** 53n - 1n, U64_MAX / 3n, U64_MAX - 1n, U64_MAX];
const AMOUNTS = [0n, 1n, 2n, 999n, 1_000n, 1_001n, 1_002n, 7_777n, 1_000_000n, 123_456_789_011n, 2n ** 53n, U64_MAX / 2n, U64_MAX - 1n, U64_MAX];
const SEEDS = [1, 2, 3, 0x51f1, 0xbeef, 20261212];
const OPS_PER_SCENARIO = 14;

function pick<T>(r: () => number, xs: readonly T[]): T {
  return xs[Math.floor(r() * xs.length)]!;
}
function randBig(r: () => number, max: bigint): bigint {
  if (max <= 0n) return 0n;
  const hi = BigInt(Math.floor(r() * 2 ** 32));
  const lo = BigInt(Math.floor(r() * 2 ** 32));
  return ((hi << 32n) | lo) % (max + 1n);
}
/** Partial-withdraw sizes: 1, half, all-but-one, all, random. */
function pickShares(r: () => number, held: bigint): bigint {
  const opts = [1n, held / 2n, held - 1n, held, randBig(r, held)];
  return pick(r, opts);
}

function runScenario(v: Vault, r: () => number): void {
  v.check();
  // Make sure the tracked user gets in first so most steps value a real claim.
  v.deposit(pick(r, AMOUNTS), true);
  v.check();
  for (let i = 0; i < OPS_PER_SCENARIO; i++) {
    const op = Math.floor(r() * 7);
    if (op === 0) v.deposit(pick(r, AMOUNTS), true);
    else if (op === 1) v.deposit(pick(r, AMOUNTS), false);
    else if (op === 2) v.pnl(r() < 0.5 ? randBig(r, v.N / 3n + 7n) : -randBig(r, v.N / 4n + 1n));
    else if (op === 3) { if (v.request(pickShares(r, v.held))) { v.check(); v.execute(); } }
    else if (op === 4) { if (v.request(pickShares(r, v.held))) { v.check(); v.cancel(); } }
    else if (op === 5) v.otherRedeem(pickShares(r, v.S - v.dead - v.held - v.escrow));
    else { if (v.request(v.held)) { v.check(); v.execute(); } } // full exit
    v.check();
  }
}

function newCounters(): Counters {
  return { steps: 0, deposits: 0, genesisDeposits: 0, refusedDeposits: 0, redeems: 0, partialRedeems: 0, refusedRedeems: 0, valueChecks: 0, claimValueChecks: 0, roundingBoundaryChecks: 0, oneShareChecks: 0, u64Checks: 0, zeroSupplyChecks: 0, sdkDustZero: 0 };
}

describe("LP vault position: indexer row vs SDK share/NAV math vs program redeem", () => {
  it("SDK pure math == program port on the full (amount|shares) x supply x NAV grid", () => {
    let cases = 0;
    const bad: string[] = [];
    for (const S of SUPPLIES) for (const N of NAVS) {
      for (const a of AMOUNTS) {
        cases += 1;
        const sdk = lpSharesForDepositP2b(a, S, N);
        // Engine primitive + the wrapper's amount==0 / shares==0 refusals (:34546, :34882): null <=> refused.
        const eng = a === 0n ? null : S === 0n ? a : N === 0n ? null : (a * S) / N || null;
        if (sdk !== eng) bad.push(`deposit a=${a} S=${S} N=${N} sdk=${sdk} prog=${eng}`);
      }
      for (const k of [0n, 1n, 2n, S / 2n, S - 1n, S, S + 1n]) {
        if (k < 0n) continue;
        cases += 1;
        const sdk = lpAtomsForRedemptionP2b(k, S, N);
        const eng = S === 0n || k > S ? null : (k * N) / S;
        if (sdk !== eng) bad.push(`redeem k=${k} S=${S} N=${N} sdk=${sdk} prog=${eng}`);
        // Rounding direction: floor, never above the exact pro-rata value.
        if (sdk !== null && sdk * S > k * N) bad.push(`redeem rounds UP k=${k} S=${S} N=${N}`);
      }
    }
    expect(bad).toEqual([]);
    console.info("lpVault sdk-diff pure-math cases", cases);
    expect(cases).toBeGreaterThan(SUPPLIES.length * NAVS.length * AMOUNTS.length);
  }, 120_000);

  it("seeded grid: 0 mismatches between the indexer row, the SDK quote and the program payout", () => {
    const c = newCounters();
    const mm: Mismatch[] = [];
    let scenarios = 0;
    for (const seed of SEEDS) for (const [si, S] of SUPPLIES.entries()) for (const [ni, N] of NAVS.entries()) {
      // Pre-floor legacy shapes (S in 1..999) are kept as pure math inputs.
      const r = mulberry32(seed * 1_000_003 + si * 997 + ni);
      runScenario(new Vault(S, N, `seed=${seed} S0=${S} N0=${N}`, c, mm), r);
      scenarios += 1;
    }
    // Case counts (deterministic for the seeds above; printed for the PR body).
    console.info("lpVault sdk-diff grid", JSON.stringify({ scenarios, ...c, mismatches: mm.length }));
    expect(mm.slice(0, 20)).toEqual([]);
    expect(scenarios).toBe(SEEDS.length * SUPPLIES.length * NAVS.length);
    // The grid must actually reach every boundary the goal names.
    expect(c.zeroSupplyChecks).toBeGreaterThan(0);
    expect(c.genesisDeposits).toBeGreaterThan(0);
    expect(c.oneShareChecks).toBeGreaterThan(0);
    expect(c.claimValueChecks).toBeGreaterThan(1_000);
    expect(c.roundingBoundaryChecks).toBeGreaterThan(100);
    expect(c.u64Checks).toBeGreaterThan(0);
    expect(c.partialRedeems).toBeGreaterThan(50);
    expect(c.redeems).toBeGreaterThan(c.partialRedeems);
  }, 120_000);

  describe("named boundaries", () => {
    const run = (name: string, S0: bigint, N0: bigint, body: (v: Vault) => void): { c: Counters; mm: Mismatch[] } => {
      const c = newCounters();
      const mm: Mismatch[] = [];
      const v = new Vault(S0, N0, name, c, mm);
      v.check();
      body(v);
      v.check();
      return { c, mm };
    };

    it("0 supply: genesis deposit mints amount - 1000 (program), SDK quotes the pre-floor amount; indexer row matches the program", () => {
      const { mm } = run("genesis", 0n, 0n, (v) => {
        expect(v.deposit(1_000n, true)).toBe(false); // floor would mint 0: refused
        expect(v.deposit(1_001n, true)).toBe(true);
        expect(v.held).toBe(1n);
        expect(v.S).toBe(1_001n);
        // SDK deposit quote at S=0 is the full amount; the depositor actually holds 1000 fewer.
        expect(lpSharesForDepositP2b(1_001n, 0n, 0n)).toBe(1_001n);
        v.check();
        // 1 share of 1001 at NAV 1001: shown 1, paid 1.
        expect(v.request(1n)).toBe(true);
        expect(v.execute()).toBe(true);
        expect(v.sumOut).toBe(1n);
      });
      expect(mm).toEqual([]);
    });

    it("0 supply with stranded NAV and no supply: both refuse to price, no value shown", () => {
      const { c, mm } = run("zero-supply-nav", 0n, 5n, () => {});
      expect(c.zeroSupplyChecks).toBe(2);
      expect(mm).toEqual([]);
    });

    it("rounding boundary: NAV 10 over 3 shares, partial 1 + rest", () => {
      const { mm } = run("ten-over-three", 3n, 10n, (v) => {
        expect(v.deposit(4n, true)).toBe(true); // floor(4*3/10) = 1 share
        expect(v.held).toBe(1n);
        v.pnl(3n);
        v.check();
        expect(v.request(1n)).toBe(true);
        expect(v.execute()).toBe(true);
      });
      expect(mm).toEqual([]);
    });

    it("u64 max: genesis deposit of u64::MAX, NAV at u64::MAX, partial withdrawals", () => {
      const { mm } = run("u64max", 0n, 0n, (v) => {
        expect(v.deposit(U64_MAX, true)).toBe(true);
        expect(v.held).toBe(U64_MAX - MIN_LIQ);
        v.check();
        expect(v.request(v.held / 3n)).toBe(true);
        expect(v.execute()).toBe(true);
        v.check();
        expect(v.request(1n)).toBe(true);
        expect(v.execute()).toBe(true);
        v.check();
        expect(v.request(v.held)).toBe(true);
        expect(v.execute()).toBe(true);
        expect(v.held + v.escrow).toBe(0n);
      });
      expect(mm).toEqual([]);
    });

    it("dust redemption: SDK quotes 0 atoms, program refuses; shares stay, no indexer event", () => {
      const { c, mm } = run("dust", 1_000_000n, 1_000n, (v) => {
        expect(v.deposit(1n, true)).toBe(true); // 1_000 shares for 1 atom (at the collapse edge)
        v.pnl(-990n); // NAV 1001 -> 11 after a loss
        v.check();
        expect(v.request(1n)).toBe(true);
        expect(v.execute()).toBe(false); // floor(1*11/1_001_000) = 0
        v.cancel();
      });
      expect(c.sdkDustZero).toBe(1);
      expect(mm).toEqual([]);
    });

    it("price-collapse gate: program refuses, SDK still quotes (SDK-only gap, no indexer event)", () => {
      const { c, mm } = run("collapse", 1_000_001n, 1_000n, (v) => {
        expect(lpSharesForDepositP2b(1n, 1_000_001n, 1_000n)).toBe(1_000n);
        expect(v.deposit(1n, true)).toBe(false);
        expect(v.events.length).toBe(0);
      });
      expect(c.refusedDeposits).toBe(1);
      expect(mm).toEqual([]);
    });

    it("documents the supply input: registry shares (incl. the dead floor), not LP mint supply", () => {
      // The program prices on registry.total_lp_shares_outstanding (v16_program.rs:36152), which
      // includes the 1000 never-minted dead shares. Mint supply = S - 1000 would show MORE.
      const S = 1_001n, N = 1_001n, claim = 1n;
      const right = lpAtomsForRedemptionP2b(claim, S, N)!;
      const mintSupplyValue = (claim * N) / (S - MIN_LIQ);
      expect(right).toBe(1n);
      expect(mintSupplyValue).toBe(1_001n);
    });
  });
});
