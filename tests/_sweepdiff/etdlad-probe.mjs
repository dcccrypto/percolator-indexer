// Scratch: does the ETDLAd wrapper emit decodable v2.2 event tokens on devnet, and does any tx mix it with 6kpg?
import { Connection, PublicKey } from "@solana/web3.js";
import { writeFileSync } from "node:fs";
const c = new Connection("https://api.devnet.solana.com", "confirmed");
const ETD = "ETDLAdiAyWnEUngspYczTXUceT6X8f92eZQvr8nmSkWB", K = "6kpg2wi7vwkn7E9rvodXSktYRhna8TWjiZrC1dBek6NM";
const N = Number(process.argv[2] ?? 25);
const out = { probed: 0, withData: 0, decodable: 0, mixed: 0, sigs: [], range: [] };
for (const pid of [ETD]) {
  const sigs = await c.getSignaturesForAddress(new PublicKey(pid), { limit: N });
  out.range = [sigs[0]?.blockTime, sigs.at(-1)?.blockTime].map((t) => t && new Date(t * 1000).toISOString());
  out.total = sigs.length;
  for (const s of sigs.filter((x) => !x.err)) {
    let tx = null;
    for (let a = 0; a < 4 && !tx; a++) { try { tx = await c.getTransaction(s.signature, { maxSupportedTransactionVersion: 1 }); } catch { await new Promise((r) => setTimeout(r, 2500)); } }
    await new Promise((r) => setTimeout(r, 1200));
    if (!tx) continue;
    out.probed++;
    const lm = tx.meta?.logMessages ?? [];
    // tokens emitted directly under an ETDLAd frame
    const stack = []; let etdTok = 0, etdDec = 0;
    for (const l of lm) {
      const m = /^Program (\S+) invoke \[\d+\]$/.exec(l); if (m) { stack.push(m[1]); continue; }
      if (/^Program (\S+) (success|failed)/.test(l)) { stack.pop(); continue; }
      if (l.startsWith("Program data: ") && stack.at(-1) === ETD) {
        etdTok++;
        const b = Buffer.from(l.slice(14), "base64");
        if (b[0] >= 1 && b[0] <= 3 && b[1] === 1) etdDec++;
      }
    }
    const mixed = lm.some((l) => l.startsWith(`Program ${K} invoke`));
    if (etdTok) out.withData++; if (etdDec) out.decodable++; if (mixed) out.mixed++;
    out.sigs.push({ sig: s.signature.slice(0, 12), etdTok, etdDec, mixed });
  }
}
writeFileSync(process.argv[3] ?? "/tmp/J1201-etd-probe.json", JSON.stringify(out, null, 1));
console.log(JSON.stringify({ ...out, sigs: undefined }));
