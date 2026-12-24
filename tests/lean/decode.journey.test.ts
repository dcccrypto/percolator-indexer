/**
 * Replays the transactions of the GREEN local Lean e2e (percolator-lean d8dee78, surfpool 1.10) through the decoder and compares
 * the rows with the e2e's OWN journey record (the oracle: `journey.jsonl`, written by Toly's phase tool from the portfolio state it
 * read after every step). Compared 1:1: every fill (side, size, market, trader), the deposits and withdrawals (amounts), the
 * liquidation (victim, size, liquidator fee), the LP-vault deposits/withdrawals, the market rows (vs the deploy manifest).
 * Prices and fees are not in the journey; they are checked against two independent accounting identities (see below).
 */
import { describe, expect, it } from "vitest";
import { bySig, decodeFixture, journey, manifest, txs, type JourneyRow } from "./fixture.js";
import { dexTotalRewards } from "../../src/lean/layout.js";
import { stateReaderFromBase64 } from "../../src/lean/tx.js";

const MARKET: Record<string, string> = { BTC: manifest.markets.BTC.market, ETH: manifest.markets.ETH.market };
const FILL = /\.(short-|long-|close\.)(BTC|ETH)/;

/** raw basis of `market` after a journey row (0 when the leg is absent), from the e2e's own state read */
const rawAfter = (r: JourneyRow, sym: string): bigint => BigInt((r.info?.legs ?? []).find((l: any) => l.m === sym)?.raw ?? "0");

describe("Lean decoder replays the e2e journey 1:1", () => {
  const rows = journey.filter((r) => r.sig && r.ok);

  it("every successful journey transaction is in the fixture", () => {
    for (const r of rows) expect(bySig.has(r.sig!), r.id).toBe(true);
  });

  describe("fills (TradeWithMatcher)", () => {
    const fills = rows.filter((r) => FILL.test(r.id));
    // per (user, symbol) the raw basis before the first fill is 0; each next row's "before" is the previous row's "after"
    const held = new Map<string, bigint>();
    const expected = rows.filter((r) => FILL.test(r.id) || r.id === "M1.liq").flatMap((r) => {
      if (r.id === "M1.liq") {
        // the takeover hands the victim's leg (journey: "legs ETH:1:466666") to the liquidator's portfolio
        held.set(`${r.user}|ETH`, BigInt(/legs ETH:1:(\d+)\)/.exec(r.what)![1]));
        return [];
      }
      const sym = /(BTC|ETH)/.exec(r.id)![1];
      const key = `${r.user}|${sym}`;
      const before = held.get(key) ?? 0n;
      const after = rawAfter(r, sym);
      held.set(key, after);
      // direction of the taker's trade: an opening "short-" sells, "long-" buys; "close SHORT" buys back, "close LONG" sells
      const side = r.id.includes(".short-") ? "short" : r.id.includes(".long-") ? "long" : /close SHORT/.test(r.what) ? "long" : "short";
      return [{ r, sym, before, after, qty: after > before ? after - before : before - after, side }];
    });

    it("the journey has the fills we expect (16)", () => {
      expect(fills.length).toBe(16);
    });

    for (const e of expected) {
      it(`${e.r.id}: one row, ${e.side} ${e.qty} ${e.sym}`, () => {
        const d = decodeFixture(bySig.get(e.r.sig!)!);
        expect(d.trades, JSON.stringify(d.unresolved)).toHaveLength(1);
        const t = d.trades[0];
        expect(t.slab_address).toBe(MARKET[e.sym]);
        expect(t.side).toBe(e.side);
        expect(t.size).toBe(e.qty.toString()); // size == the change of the taker's rawBasis the journey read
        expect(t.is_liquidation).toBe(false);
        expect(t.size_provenance).toBe("matcher_exact");
        expect(t.asset_index).toBe(0);
        expect(t.leg_index).toBe(0);
        // the Core requires the taker OWNER to sign: the trader is one of the transaction's signers
        const signers = bySig.get(e.r.sig!)!.tx.transaction.message.accountKeys.filter((k: any) => k.signer).map((k: any) => k.pubkey);
        expect(signers).toContain(t.trader);
        expect(d.unresolved).toEqual([]);
      });
    }

    it("one trader per user, distinct across users", () => {
      const byUser = new Map<string, Set<string>>();
      for (const e of expected) {
        const t = decodeFixture(bySig.get(e.r.sig!)!).trades[0];
        byUser.set(e.r.user!, (byUser.get(e.r.user!) ?? new Set()).add(t.trader));
      }
      expect([...byUser.values()].every((s) => s.size === 1)).toBe(true);
      expect(new Set([...byUser.values()].map((s) => [...s][0])).size).toBe(byUser.size);
    });

    // INDEPENDENT CHECK of price AND fee for the opening fills. Opening fills happen at a constant mark, and the taker's
    // total equity (capital + lockedMm, which the journey read through Toly's own parser) falls by exactly
    //   fee + |execPrice - mark| * qty / 1e6      (the taker pays the spread of selling below / buying above the mark; Core
    //   applyExecSpread) .
    // So the decoded price and fee must reproduce each fill's equity change within rounding (<= 2 atoms).
    describe("price and fee reproduce the taker's equity change (opening fills)", () => {
      const equity = (r: JourneyRow) => BigInt(r.info.capital) + BigInt(r.info.lockedMm);
      const opening = expected.filter((e) => /\.(short-|long-)/.test(e.r.id));
      const deposit = new Map(journey.filter((r) => /\.open$/.test(r.id) || /\.cap\.open$/.test(r.id)).map((r) => [r.user, -BigInt(r.dUsdc!)]));
      let prevEq = new Map<string, bigint>();
      for (const e of opening) {
        it(e.r.id, () => {
          const user = e.r.user!;
          const before = prevEq.get(user) ?? deposit.get(user)!;
          const eqNow = equity(e.r);
          prevEq.set(user, eqNow);
          const t = decodeFixture(bySig.get(e.r.sig!)!).trades[0];
          const d = decodeFixture(bySig.get(e.r.sig!)!);
          const fill = d.events.find((x) => x.kind === "fill")!;
          const mark = BigInt(fill.detail.mark_price_e6 as string);
          const exec = BigInt(fill.detail.exec_price_e6 as string);
          const spread = ((exec > mark ? exec - mark : mark - exec) * BigInt(t.size as string)) / 1_000_000n;
          const feeAtoms = BigInt(fill.detail.fee_atoms as string);
          const paid = before - eqNow;
          expect(paid >= spread + feeAtoms - 2n && paid <= spread + feeAtoms + 2n, `equity paid ${paid} vs spread ${spread} + fee ${feeAtoms}`).toBe(true);
          expect(t.price).toBe(Number(exec) / 1e6);
          expect(t.fee).toBe(Number(feeAtoms) / 1e6);
        });
      }
    });

    it("every fill's fee equals the Dex totalRewards change of its transaction (a second account, a second offset)", () => {
      for (const e of expected) {
        const t = bySig.get(e.r.sig!)!;
        const rd = stateReaderFromBase64(t.accountStates);
        const dexKey = Object.keys(t.accountStates).find((k) => dexTotalRewards(rd(k)?.post) !== null)!;
        const delta = dexTotalRewards(rd(dexKey)!.post)! - dexTotalRewards(rd(dexKey)!.pre)!;
        const fee = BigInt(decodeFixture(t).events.find((x) => x.kind === "fill")!.detail.fee_atoms as string);
        expect(fee, e.r.id).toBe(delta);
      }
    });
  });

  describe("liquidation (op 12, mode 1 takeover)", () => {
    const r = journey.find((x) => x.id === "M1.liq")!;
    it("row: victim, side, size, liquidator fee", () => {
      const d = decodeFixture(bySig.get(r.sig!)!);
      expect(d.trades).toHaveLength(1);
      const t = d.trades[0];
      const m = /ETH leg of (\w{8}).*legs ETH:1:(\d+)\) into (\w{8})/.exec(r.what)!;
      expect(t.is_liquidation).toBe(true);
      expect(t.size).toBe(m[2]); // 466666 from the journey's own "victim before" state
      expect(t.side).toBe("long"); // ETH:1 = long
      expect(t.slab_address).toBe(MARKET.ETH);
      const ixIndex = bySig.get(r.sig!)!.tx.transaction.message.instructions.findIndex((i: any) => i.programId === manifest.programs.core && i.data && i.accounts.length >= 9);
      expect(t.leg_index).toBe(1000 + ixIndex * 100); // the v2.2 liquidation-marker key convention
      expect(t.fee).toBe(Number(BigInt(r.dUsdc!)) / 1e6); // the liquidator's wallet delta (3.373995 USDC)
      const ev = d.events.find((x) => x.kind === "liquidation")!;
      expect(ev.subject!.startsWith(m[1])).toBe(true); // victim portfolio
      expect((ev.detail.takeover_portfolio as string).startsWith(m[3])).toBe(true); // liquidator's portfolio
      expect(ev.detail.liquidator_fee_atoms).toBe(String(BigInt(r.after!.usdc) - BigInt(r.before!.usdc))); // the journey's own wallet delta
      expect(d.unresolved).toEqual([]);
    });
  });

  describe("deposits / withdrawals (collateral)", () => {
    for (const r of rows.filter((x) => /(\.open|cap\.open)$/.test(x.id))) {
      it(`${r.id}: collateral_deposit = -wallet delta`, () => {
        const ev = decodeFixture(bySig.get(r.sig!)!).events.filter((x) => x.kind === "collateral_deposit");
        expect(ev).toHaveLength(1);
        expect(ev[0].amount).toBe((-BigInt(r.dUsdc!)).toString());
        expect(ev[0].detail.verified_by_token_delta).toBe(true);
      });
    }
    for (const r of rows.filter((x) => /withdraw-all|\.ben-wd$|M1\.ben-wd/.test(x.id))) {
      it(`${r.id}: collateral_withdraw = wallet delta`, () => {
        const ev = decodeFixture(bySig.get(r.sig!)!).events.filter((x) => x.kind === "collateral_withdraw");
        expect(ev).toHaveLength(1);
        expect(ev[0].amount).toBe(BigInt(r.dUsdc!).toString());
        expect(ev[0].detail.verified_by_token_delta).toBe(true);
      });
    }
    it("portfolio open + close", () => {
      const opens = rows.filter((x) => /\.open$/.test(x.id) && !/vault/.test(x.id));
      for (const r of opens) expect(decodeFixture(bySig.get(r.sig!)!).events.some((x) => x.kind === "portfolio_open")).toBe(true);
      for (const r of rows.filter((x) => /close-account$/.test(x.id))) {
        const ev = decodeFixture(bySig.get(r.sig!)!).events.find((x) => x.kind === "account_close")!;
        expect(ev.detail.account_kind).toBe("portfolio");
      }
    });
  });

  describe("PercolatorVault (LP) -> lp_vault_events", () => {
    const L = (id: string) => journey.find((x) => x.id === id)!;
    it("L1 deposit $300: collateral and minted shares", () => {
      const r = L("L1.vault-deposit");
      const ev = decodeFixture(bySig.get(r.sig!)!).lpVaultEvents;
      expect(ev).toHaveLength(1);
      expect(ev[0].kind).toBe("deposit");
      expect(ev[0].collateralAtoms).toBe(-BigInt(r.dUsdc!));
      expect(ev[0].lpAmount).toBe(BigInt(r.info.rc.shares)); // first deposit onto a fresh receipt: shares == the receipt's shares
      expect(ev[0].registry).toBe(r.info.rc.vault);
      expect(ev[0].user).toBe(r.info.rc.owner);
    });
    it("the vault's own core DepositCollateral (CPI) is flagged so a 'user deposits' sum can exclude it", () => {
      const ev = decodeFixture(bySig.get(L("L1.vault-deposit").sig!)!).events.filter((e) => e.kind === "collateral_deposit");
      expect(ev).toHaveLength(1);
      expect(ev[0].detail.via_cpi).toBe(true);
      expect(ev[0].detail.parent_program).toBe(manifest.programs.vault);
      expect(ev[0].inner_index).toBeGreaterThanOrEqual(0);
    });
    it("L2 top-up $50: minted = receipt shares after - before", () => {
      const r = L("L2.vault-topup");
      const ev = decodeFixture(bySig.get(r.sig!)!).lpVaultEvents;
      expect(ev[0].collateralAtoms).toBe(50_000_000n);
      expect(ev[0].lpAmount).toBe(BigInt(r.info.shares) - BigInt(L("L1.vault-deposit").info.rc.shares));
    });
    it("L4/L8 requests and L6 cancel", () => {
      expect(decodeFixture(bySig.get(L("L4.vault-request-half").sig!)!).lpVaultEvents.map((e) => [e.kind, e.lpAmount])).toEqual([["request_redeem", 174831610n]]);
      const all = BigInt(/ALL (\d+) shares/.exec(L("L8.vault-request-all").what)![1]);
      expect(decodeFixture(bySig.get(L("L8.vault-request-all").sig!)!).lpVaultEvents.map((e) => [e.kind, e.lpAmount])).toEqual([["request_redeem", all]]);
      expect(decodeFixture(bySig.get(L("L6.vault-cancel").sig!)!).lpVaultEvents.map((e) => e.kind)).toEqual(["cancel_redeem"]);
    });
    it("L12 withdraw: payout = journey's predicted payout = wallet delta; burn = the queued shares", () => {
      const r = L("L12.vault-withdraw");
      const ev = decodeFixture(bySig.get(r.sig!)!).lpVaultEvents;
      expect(ev).toHaveLength(1);
      expect(ev[0].kind).toBe("execute_redeem");
      expect(ev[0].collateralAtoms).toBe(BigInt(r.info.predicted));
      expect(ev[0].collateralAtoms).toBe(BigInt(r.dUsdc!));
      expect(ev[0].lpAmount).toBe(BigInt(/all (\d+) queued shares/.exec(r.what)![1]));
    });
    it("a failed vault transaction produces nothing", () => {
      for (const id of ["L3.vault-dust", "L5.vault-request-twice", "L9.vault-withdraw-early", "L13.vault-double-withdraw"]) {
        const t = bySig.get(L(id).sig!)!;
        const d = decodeFixture(t);
        expect([d.trades.length, d.events.length, d.lpVaultEvents.length, d.unresolved.length], id).toEqual([0, 0, 0, 0]);
      }
    });
  });

  describe("markets (op 2) vs the deploy manifest", () => {
    const created = txs.flatMap((t) => decodeFixture(t).markets);
    it("both markets, exactly the manifest's parameters", () => {
      expect(created.map((m) => m.row.slab_address).sort()).toEqual([manifest.markets.BTC.market, manifest.markets.ETH.market].sort());
      for (const sym of ["BTC", "ETH"] as const) {
        const m = created.find((x) => x.row.slab_address === manifest.markets[sym].market)!;
        expect(m.row.oracle_authority).toBe(manifest.markets[sym].oracleAuth);
        expect(m.row.trading_fee_bps).toBe(manifest.markets[sym].tradeFeeBps);
        expect(m.row.initial_price_e6).toBe(Number(manifest.markets[sym].initPrice));
        expect(m.row.mint_address).toBe(manifest.usdc);
        expect(m.row.max_leverage).toBe(20); // imBps 500
      }
    });
  });

  describe("what is deliberately not decoded", () => {
    it("the only unresolved items are the deploy-phase fills that surfpool did not profile (no account state)", () => {
      const all = txs.flatMap((t) => decodeFixture(t).unresolved.map((u) => ({ sig: t.signature, ...u })));
      expect(all.length).toBeGreaterThan(0);
      for (const u of all) {
        expect(u.op).toBe("TradeWithMatcher");
        expect(u.reason).toContain("matcher ctx POST state missing");
        expect(Object.keys(bySig.get(u.sig)!.accountStates)).toHaveLength(0);
      }
    });
    it("adapter cranks / UpdateOracle / RefreshLeg are counted as ignored, never as rows", () => {
      let ignored = 0;
      for (const t of txs) {
        const d = decodeFixture(t);
        ignored += d.ignored.length;
      }
      expect(ignored).toBeGreaterThan(100);
    });
    it("a transaction with no Lean program decodes to nothing", () => {
      const t = txs[0];
      const d = decodeFixture(t, { core: new Set(["11111111111111111111111111111111"]) });
      expect([d.trades.length, d.events.length, d.markets.length, d.lpVaultEvents.length]).toEqual([0, 0, 0, 0]);
    });
  });

  it("position conservation: the decoded rows net every trader to flat in every market, like the e2e's final state", () => {
    // signed qty per (trader, market): buys +, sells -, a liquidation takeover moves the victim's size to the liquidator
    const net = new Map<string, bigint>();
    const add = (who: string, market: string, q: bigint) => net.set(`${who}|${market}`, (net.get(`${who}|${market}`) ?? 0n) + q);
    const userRows = rows.filter((r) => FILL.test(r.id) || r.id === "M1.liq");
    for (const r of userRows) {
      const d = decodeFixture(bySig.get(r.sig!)!);
      for (const tr of d.trades) {
        const q = BigInt(tr.size as string);
        if (tr.is_liquidation) {
          const ev = d.events.find((x) => x.kind === "liquidation")!;
          add(tr.trader, tr.slab_address, tr.side === "long" ? -q : q); // victim loses the position
          add(ev.detail.takeover_owner as string, tr.slab_address, tr.side === "long" ? q : -q); // liquidator takes it over
        } else {
          add(tr.trader, tr.slab_address, tr.side === "long" ? q : -q);
        }
      }
    }
    expect(net.size).toBe(4); // lena BTC, ben ETH, ines BTC, ines ETH
    for (const [k, v] of net) expect(v, k).toBe(0n); // the e2e's final state: every user flat
  });
});
