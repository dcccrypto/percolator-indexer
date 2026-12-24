/**
 * FeedRelay v3: halt / register / retire / holdNotActive are recorded; a normal crank and a live hold are not; the price + funding step
 * a landed crank sends to Core (UpdateOracle) is recorded as a relay_crank event (this is how "funding accrues and is paid via the relay"
 * shows up in the database).
 */
import { describe, expect, it } from "vitest";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { CORE, RELAY, bytes, coreIx, key, le64, log64, programs, synthTx, type SynthIx } from "./synth.js";

const cfg = key("RelayCfg"), market = key("Mkt"), source = key("Source"), relayPda = key("RelayPda"), root = key("Root"), guardian = key("Guardian"), registrar = key("Registrar");
const noState = () => undefined;
const crank = (logs?: string[]): SynthIx => ({ program: RELAY, depth: 1, accounts: [cfg, market, source, relayPda, CORE, root], data: Uint8Array.from([3]), logs });
const updateOracle = (price: bigint, sign: number, fund: bigint): SynthIx => coreIx(4, [market, relayPda], [...le64(price), sign, ...le64(fund)], 2);

describe("FeedRelay crank: the funding the relay pays", () => {
  it("a landed crank records price + funding units from the Core UpdateOracle it sent", () => {
    const d = decodeLeanTransaction(synthTx([crank([log64(123, 31_000_000, 1, 4200, 17)]), updateOracle(31_000_000n, 1, 4200n)]), programs, noState);
    const e = d.events.filter((x) => x.kind === "relay_crank");
    expect(e).toHaveLength(1);
    expect(e[0]).toMatchObject({ slab_address: market, subject: cfg, amount: "4200" });
    expect(e[0].detail).toMatchObject({ price_e6: "31000000", fund_sign: 1, fund_units_e6: "4200", funded: true, crank_count: "17", evidence: "core_ix+evt_crank" });
    expect(d.unresolved).toEqual([]);
    expect(d.ignored.some((i) => i.program === "relay" && i.name.startsWith("EVT_CRANK"))).toBe(true);
  });
  it("works from the instruction alone when the logs are missing", () => {
    const d = decodeLeanTransaction(synthTx([crank(), updateOracle(30_000_000n, 0, 0n)], { noLogs: true }), programs, noState);
    const e = d.events.find((x) => x.kind === "relay_crank")!;
    expect(e.detail).toMatchObject({ funded: false, crank_count: null, evidence: "core_ix" });
  });
  it("an EVT_CRANK that disagrees with the Core update is refused", () => {
    const d = decodeLeanTransaction(synthTx([crank([log64(123, 31_000_000, 1, 4201, 17)]), updateOracle(31_000_000n, 1, 4200n)]), programs, noState);
    expect(d.events.some((x) => x.kind === "relay_crank")).toBe(false);
    expect(d.unresolved[0].reason).toContain("EVT_CRANK");
  });
  it("from the upgrade slot on the relay counts in K units (10,000 per price unit): the row keeps price units, fund_k is exact", () => {
    const go = (k: bigint, event: number | bigint, from?: number) => decodeLeanTransaction(synthTx([crank([log64(123, 31_000_000, 1, event, 17)]), updateOracle(31_000_000n, 1, k)]), { ...programs, relayKUnitsFromSlot: from }, noState);
    const slot = synthTx([]).slot, row = (d: ReturnType<typeof go>) => d.events.filter((x) => x.kind === "relay_crank")[0];
    expect(row(go(42_000_000n, 42_000_000, slot))).toMatchObject({ amount: "4200", detail: { fund_units_e6: "4200", fund_k: "42000000", funded: true } });
    expect(row(go(12_340n, 12_340, slot))).toMatchObject({ amount: "1", detail: { fund_units_e6: "1.234", fund_k: "12340", funded: true } });
    expect(row(go(5n, 5, slot))).toMatchObject({ amount: "0", detail: { fund_units_e6: "0.0005", funded: true } }); // less than one price unit is still funding
    for (const from of [slot + 1, undefined]) expect(row(go(4200n, 4200, from))).toMatchObject({ amount: "4200", detail: { fund_units_e6: "4200", fund_k: "42000000" } }); // before the upgrade
    expect(go(42_000_000n, 4200, slot).unresolved[0].reason).toContain("EVT_CRANK");
    expect(row(go(0n, 0, slot)).detail).toMatchObject({ fund_units_e6: "0", fund_k: "0", funded: false });
  });
  it("a Core UpdateOracle NOT sent by the relay (a keeper) stays ignored", () => {
    const d = decodeLeanTransaction(synthTx([updateOracle(30_000_000n, 0, 0n).depth === 2 ? { ...updateOracle(30_000_000n, 0, 0n), depth: 1 } : crank()]), programs, noState);
    expect(d.events.filter((x) => x.kind === "relay_crank")).toEqual([]);
    expect(d.ignored[0]).toMatchObject({ program: "core", op: 4 });
  });
  it("a live hold (target > 0) and a normal crank with no Core call write no row", () => {
    const d = decodeLeanTransaction(synthTx([crank([log64(127, 31_000_000, 3, 10, 0)])]), programs, noState);
    expect(d.events).toEqual([]);
  });
});

describe("FeedRelay admin events", () => {
  it("holdNotActive (EVT_HOLD target 0) is recorded with the market status", () => {
    const d = decodeLeanTransaction(synthTx([crank([log64(127, 0, 0, 0, 3)])]), programs, noState);
    expect(d.events).toHaveLength(1);
    expect(d.events[0]).toMatchObject({ kind: "relay_hold_not_active", slab_address: market });
    expect(d.events[0].detail).toMatchObject({ market_status: "3" });
  });
  it("SetHalt, RegisterSource, RetireSource", () => {
    const halt: SynthIx = { program: RELAY, depth: 1, accounts: [cfg, guardian], data: Uint8Array.from([2, 1]), logs: [log64(122, 1, 0, 0, 0)] };
    const reg: SynthIx = { program: RELAY, depth: 1, accounts: [root, registrar, source], data: bytes(5, [5, 1]), logs: [log64(125, 4, 1, 0, 0)] };
    const ret: SynthIx = { program: RELAY, depth: 1, accounts: [root, registrar], data: Uint8Array.from([6, 3]), logs: [log64(126, 3, 0, 0, 0)] };
    const d = decodeLeanTransaction(synthTx([halt, reg, ret]), programs, noState);
    expect(d.events.map((e) => e.kind)).toEqual(["relay_halt", "relay_register", "relay_retire"]);
    expect(d.events[0]).toMatchObject({ actor: guardian, subject: cfg });
    expect(d.events[0].detail).toMatchObject({ halted: true });
    expect(d.events[1].detail).toMatchObject({ count: "4", feed_type: "1", source });
    expect(d.events[2].detail).toMatchObject({ idx: "3" });
  });
  it("InitRelay's own EVT_HALT (frame op 0) is not a halt", () => {
    const init: SynthIx = { program: RELAY, depth: 1, accounts: [cfg], data: Uint8Array.from([0]), logs: [log64(122, 0, 1, 0, 0)] };
    expect(decodeLeanTransaction(synthTx([init]), programs, noState).events).toEqual([]);
  });
});
