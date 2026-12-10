#!/bin/bash
# run-fillpath.sh <name> : the indexer's own fill-path test files in copy c-<name>
D=/tmp/sdksmoke-1210
N=$1
cd "$D/c-$N"
FILES="tests/parsers/v22FillEvents.test.ts tests/parsers/v22FillEvents.edges.test.ts tests/parsers/v22FillEvents.edges.killers.test.ts tests/v22-log-events-wiring.test.ts tests/v22-liquidation-marker.test.ts tests/evict119-tradecpi-wiring.test.ts tests/routes/webhook.evict119.killers.test.ts tests/routes/webhook.v22-log-events.test.ts tests/services/v22LogEvents.test.ts tests/matcher-fill.test.ts"
npx -y pnpm@10 vitest run $FILES --maxWorkers=4 --testTimeout 120000 --reporter=json --outputFile="$D/out/fill-$N.json" > "$D/out/fill-$N.log" 2>&1
RC=$?
node -e '
const r=require(process.argv[1]);
const f=r.testResults.flatMap(t=>t.assertionResults.filter(a=>a.status==="failed").map(a=>t.name.split("/tests/")[1]+" :: "+a.title));
console.log(process.argv[2],"rc",process.argv[3],"pass",r.numPassedTests,"/",r.numTotalTests,"failed",f.length);
for (const x of f.slice(0,12)) console.log("  ",x);
' "$D/out/fill-$N.json" "$N" "$RC"
