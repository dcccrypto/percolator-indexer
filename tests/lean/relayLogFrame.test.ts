/**
 * Defect found by the M2 journey replay: a companion log line was attributed to the most recently INVOKED frame, not to the frame on
 * top of the stack. FeedRelay's Crank logs EVT_CRANK AFTER its Core UpdateOracle CPI returned, so the line was handed to the (finished)
 * Core frame, the relay's own frame saw no EVT_CRANK and relay_crank lost the program's crank counter (`crank_count: null`).
 */
import { describe, expect, it } from "vitest";
import { decodeCompanionLog64 } from "../../src/lean/events.js";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";
import { programsFromJson } from "../../src/lean/ingest.js";
import fs from "node:fs";
import path from "node:path";

const RELAY = "HUYdE4xYEgxnqTj6PHL8i2hnwsdvBobR2Ze3dtXcMmyY", CORE = "BtWwPpGRNRAkYD4ug5P1asKH8YoLt68hEHmNtPnvEdSV", CB = "ComputeBudget111111111111111111111111111111";
// the real log of a landed FeedRelay crank (local simnet, journey run ownercheck), trimmed to its frames
const LOGS = [
  `Program ${CB} invoke [1]`, `Program ${CB} success`,
  `Program ${RELAY} invoke [1]`, `Program ${CORE} invoke [2]`, `Program ${CORE} consumed 674 of 1396630 compute units`, `Program ${CORE} success`,
  "Program log: 0x7b, 0x8f0d180, 0x0, 0xb, 0x4",
  `Program ${RELAY} consumed 4037 of 1399850 compute units`, `Program ${RELAY} success`,
];

describe("companion log attribution follows the stack, not the last invoke", () => {
  it("a line the parent logs after its CPI returned belongs to the parent", () => {
    const [e] = decodeCompanionLog64(LOGS, new Map([[RELAY, "feedRelay" as const]]));
    expect(e.name).toBe("EVT_CRANK");
    expect(e.invokeSeq).toBe(1); // ComputeBudget = 0, the relay = 1, its Core CPI = 2
  });

  it("two sibling CPIs then a parent line: the parent's, and a child's own line stays the child's", () => {
    const logs = [
      `Program ${RELAY} invoke [1]`,
      `Program ${CORE} invoke [2]`, `Program ${CORE} success`,
      `Program ${CORE} invoke [2]`, `Program ${CORE} success`,
      "Program log: 0x7e, 0x3, 0x0, 0x0, 0x0", // EVT_? tag 126 retire idx 3 (parent frame)
      `Program ${RELAY} success`,
    ];
    const ev = decodeCompanionLog64(logs, new Map([[RELAY, "feedRelay" as const]]));
    expect(ev.map((e) => [e.name, e.invokeSeq])).toEqual([["EVT_RETIRE", 0]]);
  });

  it("the decoded relay_crank carries the program's crank counter (real captured crank)", () => {
    const dir = path.join(__dirname, "../fixtures/lean/journey");
    const facts = JSON.parse(fs.readFileSync(path.join(dir, "facts.json"), "utf8"));
    const manifest = JSON.parse(fs.readFileSync(path.join(dir, "manifest.json"), "utf8"));
    const sig = facts.relayCranks[3];
    const t = fs.readFileSync(path.join(dir, "txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l)).find((x) => x.signature === sig);
    const d = decodeLeanTransaction(leanTxFromParsed(sig, { ...t.tx, slot: t.slot, blockTime: t.blockTime }), programsFromJson(manifest.programs), () => undefined);
    const e = d.events.find((x) => x.kind === "relay_crank")!;
    expect(e.detail.crank_count).toBe("4");
    expect(e.detail.evidence).toBe("core_ix+evt_crank");
    expect(e.detail.fund_units_e6).toBe("11");
  });
});
