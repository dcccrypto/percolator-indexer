/** tsx bench/data-path/golden-gen.ts <out.json>  run on the tree BEFORE a read-path change to make the digests the test compares with */
import fs from "node:fs";
import { replay } from "./replay-lib.js";
import { digests } from "./golden.js";
fs.writeFileSync(process.argv[2], JSON.stringify(digests(await replay()), null, 1));
console.log("written", process.argv[2]);
