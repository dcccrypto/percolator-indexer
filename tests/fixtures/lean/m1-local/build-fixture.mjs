// Trim a raw capture (capture-fixtures.mjs output of an e2e run) into the committed fixture:
//   node build-fixture.mjs <e2e OUT dir> <this dir>
// Keeps (a) every transaction with a top-level instruction of the Core / vault / insurance / reward programs and the first 3
// oracle-adapter crank transactions (to exercise the "ignored" path), (b) per transaction only the account states of accounts owned
// by a Lean program (the decoder reads nothing else; token balances travel in the transaction meta), (c) the e2e journey rows,
// which are the independent oracle the tests compare against.
import fs from "node:fs";
import path from "node:path";
const [OUT, DEST] = process.argv.slice(2);
const manifest = JSON.parse(fs.readFileSync(path.join(OUT, "manifest.json"), "utf8"));
const programs = {
  core: manifest.percolator,
  adapter: manifest.oracleAdapter,
  reward: manifest.rewardModule,
  insurance: manifest.insuranceModule,
  matcher: manifest.oracleAmmMatcher,
  vault: manifest.percolatorVault,
};
const own = new Set([programs.core, programs.matcher, programs.vault, programs.insurance, programs.reward]);
const keep = new Set([programs.core, programs.reward, programs.insurance, programs.vault]);
const lines = fs.readFileSync(path.join(OUT, "fixtures/txs.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));
const rows = [];
let adapter = 0;
for (const r of lines) {
  const ixs = r.tx.transaction.message.instructions;
  const top = new Set(ixs.map((i) => i.programId));
  const lean = [...top].some((p) => keep.has(p));
  const crank = !lean && top.has(programs.adapter);
  if (!lean && !(crank && adapter++ < 3)) continue;
  const accountStates = {};
  for (let [k, v] of Object.entries(r.accountStates ?? {})) {
    // raw captures of an older capture-fixtures.mjs kept delete/unchanged as { type, raw: <account> }
    const slimRaw = (a) => ({ lamports: a.lamports, owner: a.owner, data: a.data?.[0] ?? "" });
    if ((v.type === "delete" || v.type === "unchanged") && !v.raw) continue;
    if (v.type === "delete") v = { pre: slimRaw(v.raw), post: null };
    else if (v.type === "unchanged") v = { pre: slimRaw(v.raw), post: slimRaw(v.raw) };
    // either side: a closed account is owned by the system program AFTER the transaction, by the Lean program BEFORE it
    if (own.has(v.pre?.owner) || own.has(v.post?.owner)) accountStates[k] = { pre: v.pre ? { data: v.pre.data } : v.pre, post: v.post ? { data: v.post.data } : v.post };
  }
  rows.push({ signature: r.signature, slot: r.slot, blockTime: r.blockTime, tx: r.tx, accountStates });
}
rows.sort((a, b) => a.slot - b.slot);
fs.writeFileSync(path.join(DEST, "txs.jsonl"), rows.map((r) => JSON.stringify(r)).join("\n") + "\n");
fs.copyFileSync(path.join(OUT, "journey/rows.jsonl"), path.join(DEST, "journey.jsonl"));
fs.writeFileSync(path.join(DEST, "manifest.json"), JSON.stringify({
  programs, usdc: manifest.usdc, dex: manifest.dex, markets: Object.fromEntries(Object.entries(manifest.markets).map(([k, v]) => [k, { market: v.market, marketId: v.marketId, tradeFeeBps: v.tradeFeeBps, initPrice: v.initPrice, oracleAuth: v.oracleAuth }])),
  ammCtx: manifest.ammVault.ctx, ammLpPortfolio: manifest.ammVault.lpPortfolio, vault: manifest.percolatorVault, liquidatorPortfolio: manifest.liquidator?.portfolios?.shared ?? null,
  source: { commit: manifest.commit, abi: manifest.abi, percolatorLean: "d8dee78", leanSvm: "4adb202" },
}, null, 1));
console.log(`kept ${rows.length} of ${lines.length} txs`);
