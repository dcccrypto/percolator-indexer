// Read-only dump of every v2.2 (VERSION 19) portfolio account owned by the live devnet wrapper, for
// tests/layout/portfolio.sdk-diff.test.ts. One getProgramAccounts at "confirmed" with the same filters as
// src/layout/portfolio.ts fetchPortfolios (dataSize 10,607 + VERSION 19 memcmp + KIND_PORTFOLIO memcmp), the
// slot from the response context. Output: gzipped JSON so ~90 x 10.6 KB stays small in the repo.
//
//   node tests/fixtures/portfolio-v22/dump.mjs [rpcUrl] [programId]
import { gzipSync } from "node:zlib";
import { writeFileSync } from "node:fs";

const RPC = process.argv[2] ?? "https://api.devnet.solana.com";
const PROGRAM = process.argv[3] ?? "5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe";

const body = {
  jsonrpc: "2.0",
  id: 1,
  method: "getProgramAccounts",
  params: [PROGRAM, {
    encoding: "base64",
    commitment: "confirmed",
    withContext: true,
    filters: [
      { dataSize: 10607 },
      { memcmp: { offset: 8, bytes: "2Ss" } }, // u16 LE 19 = [0x13,0x00] in base58 (= SDK portfolioFilterForLayout(LAYOUT_V22))
      { memcmp: { offset: 10, bytes: "3" } }, // KIND_PORTFOLIO = 2
    ],
  }],
};
const res = await fetch(RPC, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
const j = await res.json();
if (j.error) throw new Error(JSON.stringify(j.error));
const accounts = j.result.value
  .map((a) => ({ pubkey: a.pubkey, dataBase64: a.account.data[0] }))
  .sort((a, b) => (a.pubkey < b.pubkey ? -1 : 1));
const out = {
  source: `devnet getProgramAccounts (read-only) program ${PROGRAM}, filters dataSize 10607 + VERSION 19 @8 + kind 2 @10`,
  rpc: new URL(RPC).host, // host only: never commit a keyed RPC URL
  commitment: "confirmed",
  slot: j.result.context.slot,
  fetchedAt: new Date().toISOString(),
  count: accounts.length,
  accounts,
};
const path = new URL("./devnet-5ngg-portfolios.json.gz", import.meta.url);
writeFileSync(path, gzipSync(Buffer.from(JSON.stringify(out))));
console.log(`slot ${out.slot} accounts ${out.count} -> ${path.pathname}`);
