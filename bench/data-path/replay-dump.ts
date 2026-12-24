/** tsx bench/data-path/replay-dump.ts <out.json>   (env NETWORK=devnet PROGRAM_ID=<any base58>) */
import fs from "node:fs";
import { replay } from "./replay-lib.js";
const out = process.argv[2];
fs.writeFileSync(out, JSON.stringify(await replay()));
console.log(JSON.stringify({ out, bytes: fs.statSync(out).size }));
