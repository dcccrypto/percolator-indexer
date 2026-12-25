/** API under test on a database file, with an optional background writer that does what the live indexer does to the database while readers are served.
 *  tsx bench/data-path/serve.ts <db> <port> [--writer <market notifications per second>] [--trades <per second>]  prints event-loop delay on SIGTERM */
import http from "node:http";
import { monitorEventLoopDelay } from "node:perf_hooks";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
import { createApi } from "../../src/lean/api.js";
import { RW_MARKET_SIZE, RwMktOff } from "../../src/lean/layout.js";

const arg = (n: string, d: number) => { const i = process.argv.indexOf(n); return i > 0 ? Number(process.argv[i + 1]) : d; };
const [db, port] = [process.argv[2], Number(process.argv[3])];
const store = new LocalLeanStore(db), data = new MarketData(store.db, {}, [], Date.now);
const indexer = { lastPass: Date.now(), lastSlot: 1, passes: 1, lastErr: "", behind: false, socket: null, complete: () => true, requestsLastMinute: () => 0 };
const h = monitorEventLoopDelay({ resolution: 5 }); h.enable();
const api = createApi({ store, data, indexer, coreRules: "rewrite-v1", corsOrigins: ["*"] }) as ReturnType<typeof createApi> & { warm?: () => void };
api.warm?.();
const srv = http.createServer(api).listen(port, "127.0.0.1", () => console.log("listening"));
const wr = arg("--writer", 0), tr = arg("--trades", 0);
let slot = 600_000_000, seq = 0;
if (wr > 0) {
  const markets = data.markets();
  setInterval(() => { (data as unknown as { flush?: () => void }).flush?.(); }, 250); // the service flushes four times a second (absent in the old code)
  setInterval(() => {
    for (let i = 0; i < wr / 10; i++) {
      const b = new Uint8Array(RW_MARKET_SIZE), dv = new DataView(b.buffer);
      b.set([77, 75, 84, 80], 0); dv.setBigUint64(RwMktOff.markPrice, BigInt(1_000_000 + (seq % 1000)), true); dv.setBigUint64(RwMktOff.lastOracleSlot, BigInt(++slot), true);
      data.apply(markets[seq++ % markets.length], { data: b, owner: "x" }, slot + 1);
    }
  }, 100);
}
if (tr > 0) {
  const ins = store.deps().insertTradeRows;
  setInterval(() => { for (let i = 0; i < tr / 10; i++) void ins([{ tx_signature: "w" + seq++ + "_" + Date.now(), leg_index: 0, slab_address: "S", trader: "T", side: "long", size: 1, price: 1, fee: 0, is_liquidation: false, created_at: new Date().toISOString() } as never]); }, 100);
}
process.on("SIGTERM", () => { console.log(JSON.stringify({ eventLoopDelayMs: { p50: h.percentile(50) / 1e6, p99: h.percentile(99) / 1e6, max: h.max / 1e6 } })); srv.close(); process.exit(0); });
