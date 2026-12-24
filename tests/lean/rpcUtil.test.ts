/** src/lean/rpc-util.ts: null getTransaction fails over to the other endpoints; every configured endpoint url is scrubbed from output text. */
import { describe, expect, it } from "vitest";
import { addScrubs, red, resilientRpc } from "../../src/lean/rpc-util.js";

describe("resilientRpc", () => {
  it("a null getTransaction from endpoint 0 is asked of the others; null only if all say null", async () => {
    const a = async () => null, b = async () => ({ slot: 1 });
    expect(await resilientRpc(["a", "b"], { baseMs: 1, calls: [a, b] })("getTransaction", [])).toEqual({ slot: 1 });
    expect(await resilientRpc(["a", "b"], { baseMs: 1, calls: [a, a] })("getTransaction", [])).toBeNull();
    expect(await resilientRpc(["a", "b"], { baseMs: 1, calls: [a, b] })("getAccountInfo", [])).toBeNull(); // other methods: null is a real answer
  });
  it("a throwing endpoint is retried on the next", async () => {
    let n = 0;
    const bad = async () => { n++; throw new Error("HTTP 503"); }, good = async () => "ok";
    expect(await resilientRpc(["a", "b"], { baseMs: 1, calls: [bad, good] })("getSlot", [])).toBe("ok");
    expect(n).toBe(1);
  });
});

describe("red", () => {
  it("scrubs configured endpoint urls in every shape, plus generic keyed urls", () => {
    addScrubs("https://x.quiknode.pro/0123456789abcdef0123456789abcdef/");
    addScrubs("https://devnet.helius-rpc.com/?api-key=SECRETKEY123");
    for (const t of [
      "Failed to parse URL from x.quiknode.pro/0123456789abcdef0123456789abcdef/",
      "https:/x.quiknode.pro/0123456789abcdef0123456789abcdef/",
      "fetch https://x.quiknode.pro/0123456789abcdef0123456789abcdef/ failed",
      "devnet.helius-rpc.com/?api_key=SECRETKEY123", "SECRETKEY123", "https://rpc.example/SHORTTOKEN123/?k=v",
    ]) { const o = red(t); expect(o).not.toMatch(/0123456789abcdef|SECRETKEY123|SHORTTOKEN123/); }
  });
});
