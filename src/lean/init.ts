/** `tsx src/lean/init.ts --db <file>`: makes the service's database file with its mark, for a start in which something else (Litestream) opens the file first. Writes nothing when the mark is there; else one sentence and exit code 1. Needs no network and no manifest. */
import { ownFile } from "./local-store.js";

try { console.log(`database: ${ownFile(process.argv[process.argv.indexOf("--db") + 1])}`); } catch (e) { console.error((e as Error).message); process.exit(1); }
