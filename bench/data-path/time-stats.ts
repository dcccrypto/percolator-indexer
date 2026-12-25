/** tsx bench/data-path/time-stats.ts <db>  : cold and warm cost of the heaviest answers, in ms */
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";
const store = new LocalLeanStore(process.argv[2]), data = new MarketData(store.db, {}, [], Date.now);
const t = (f: () => unknown) => { const a = performance.now(); f(); return +(performance.now() - a).toFixed(1); };
console.log(JSON.stringify({ stats: [1, 2, 3, 4, 5].map(() => t(() => data.stats(true))), candles: [1, 2, 3].map((i) => t(() => data.candles(data.markets()[i], 3600, undefined, true))), eventsActor: [1, 2, 3].map(() => t(() => store.eventsJson({ actor: "x", limit: 100 }))), counts: [1, 2].map(() => t(() => store.counts(0))) }));
