/** A real LaunchMarket of the rewritten Launcher (tests/lean/rewrite-world/launch.ts): the market row, and the oracle found from the chain. */
import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { PublicKey } from "@solana/web3.js";
import { decodeLeanTransaction } from "../../src/lean/decode.js";
import { programsFromJson } from "../../src/lean/ingest.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { leanTxFromParsed } from "../../src/lean/tx.js";

const F = JSON.parse(readFileSync(new URL("./fixtures/rewrite-launch.json", import.meta.url), "utf8"));
const P = F.programs;
const programs = programsFromJson({ core: P.core, launcher: P.launcher, insurance: P.insurance, dex: F.dex, coreRules: "rewrite-v1" });
const account = (k: string) => ({ data: new Uint8Array(Buffer.from(F.accounts[k].data, "base64")), owner: F.accounts[k].owner as string });

async function recorded() {
  const store = new LocalLeanStore(":memory:");
  const d = decodeLeanTransaction(leanTxFromParsed(F.launch.signature, F.launch.response), programs, () => undefined);
  for (const m of d.markets) await store.deps().insertMarketRow(m.row);
  await store.deps().insertLeanEvents(d.events);
  return { store, d };
}

describe("a launched market", () => {
  it("is listed as unverified with its creator and Launcher record", async () => {
    const { d } = await recorded();
    expect(d.markets.map((m) => [m.row.slab_address, m.row.status])).toEqual([[F.market, "unverified"]]);
    expect(d.events.find((e) => e.kind === "market_created")!.detail).toMatchObject({ via: "Launcher", launcher_record: F.record });
  });

  it("index price: market -> record -> adapter cfg, only when the accounts belong to the configured programs", async () => {
    for (const oracleAdapter of [P.oracleAdapter, P.core]) {
      const { store } = await recorded();
      const data = new MarketData(store.db, { launcher: P.launcher, oracleAdapter });
      data.apply(F.market, account(F.market), 100);
      expect(data.wanted()).toContain(F.record);
      data.apply(F.record, account(F.record), 100);
      data.apply(F.adapterCfg, account(F.adapterCfg), 100);
      expect((data.stats(true).markets[F.market] as any).indexE6).toBe(oracleAdapter === P.oracleAdapter ? "149000000" : null);
    }
  });

  it("a FeedRelay cfg names its source, whose price is the index", () => {
    const relay = new PublicKey(P.insurance), cfg = new PublicKey(F.adapterCfg), source = new PublicKey(F.feed);
    const store = new LocalLeanStore(":memory:");
    const data = new MarketData(store.db, { feedRelay: relay.toBase58() }, [{ market: F.market, cfg: cfg.toBase58() }]);
    const market = account(F.market);
    market.data.set(PublicKey.findProgramAddressSync([Buffer.from("frly"), cfg.toBuffer()], relay)[0].toBytes(), 48);
    data.apply(F.market, market, 100);
    const b = new Uint8Array(352);
    b.set(Buffer.from("FRLY"));
    b[6] = 1;
    b.set(new PublicKey(F.market).toBytes(), 232);
    b.set(source.toBytes(), 72);
    data.apply(cfg.toBase58(), { data: b, owner: relay.toBase58() }, 100);
    expect(data.wanted()).toContain(source.toBase58());
    data.apply(source.toBase58(), account(F.feed), 100);
    expect((data.stats(true).markets[F.market] as any).indexE6).toBe("149000000");
  });
});
