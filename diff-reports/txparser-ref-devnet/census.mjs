// Tag census over a dir of getTransaction(jsonParsed) json files. usage: node census.mjs <dir> <wrapper>
import { readdirSync, readFileSync } from "node:fs";
const [dir, W] = process.argv.slice(2);
const A = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const b58 = (s) => { let n = 0n; for (const c of s) n = n * 58n + BigInt(A.indexOf(c)); const out = []; while (n > 0n) { out.unshift(Number(n & 255n)); n >>= 8n; } for (const c of s) { if (c === "1") out.unshift(0); else break; } return out; };
const tags = {}, perTx = {}; let n = 0, failed = 0, fillEv = 0, reduceEv = 0, v0 = 0, slots = [Infinity, 0], times = [Infinity, 0];
for (const f of readdirSync(dir)) {
  if (!f.endsWith(".json")) continue;
  const tx = JSON.parse(readFileSync(`${dir}/${f}`, "utf8"));
  n++;
  if (tx.meta?.err) failed++;
  if (tx.version === 0) v0++;
  slots = [Math.min(slots[0], tx.slot), Math.max(slots[1], tx.slot)];
  if (tx.blockTime) times = [Math.min(times[0], tx.blockTime), Math.max(times[1], tx.blockTime)];
  const ts = [];
  for (const ix of tx.transaction.message.instructions) if (ix.programId === W && ix.data) { const t = b58(ix.data)[0]; ts.push(t); tags[t] = (tags[t] ?? 0) + 1; }
  for (const g of tx.meta?.innerInstructions ?? []) for (const ix of g.instructions) if (ix.programId === W && ix.data) { const t = "inner" + b58(ix.data)[0]; tags[t] = (tags[t] ?? 0) + 1; }
  const k = [...new Set(ts)].sort((a, b) => a - b).join("+") + (tx.meta?.err ? ":FAIL" : "");
  perTx[k] = (perTx[k] ?? 0) + 1;
  for (const l of tx.meta?.logMessages ?? []) if (l.startsWith("Program data: ")) { const d = Buffer.from(l.slice(14).split(" ")[0], "base64"); if (d[0] === 1) fillEv++; if (d[0] === 2) reduceEv++; }
}
console.log(JSON.stringify({ dir, n, failed, v0, slots, times: times.map((t) => new Date(t * 1000).toISOString()), tags, perTx, dataTokFirstByte1: fillEv, firstByte2: reduceEv }, null, 0));
