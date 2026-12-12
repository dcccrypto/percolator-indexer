// node firstcall.mjs <mode>: mode=gen -> time 1st and next 50 Keypair.generate; mode=pda -> PDA first, then generate
import { performance } from "node:perf_hooks";
const mode = process.argv[2] ?? "gen";
const t0 = performance.now();
const { Keypair, PublicKey } = await import("@solana/web3.js");
const tImp = performance.now() - t0;
const out = { mode, importMs: +tImp.toFixed(1) };
if (mode === "pda") {
  const a = performance.now();
  PublicKey.findProgramAddressSync([Buffer.from("x")], new PublicKey(new Uint8Array(32).fill(7)));
  out.firstPdaMs = +(performance.now() - a).toFixed(2);
}
if (mode === "fixed") {
  const a = performance.now();
  for (let i = 0; i < 50; i++) { const b = new Uint8Array(32); b[0] = i; b[31] = 0xa5; new PublicKey(b).toBase58(); }
  out.fixed50Ms = +(performance.now() - a).toFixed(2);
} else {
  let a = performance.now();
  Keypair.generate();
  out.firstGenMs = +(performance.now() - a).toFixed(2);
  a = performance.now();
  for (let i = 0; i < 50; i++) Keypair.generate();
  out.next50Ms = +(performance.now() - a).toFixed(2);
}
console.log(JSON.stringify(out));
