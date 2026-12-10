#!/bin/bash
# run-smoke.sh <name> : the workflow's own test command in copy c-<name>, wall time + JSON result
D=/tmp/sdksmoke-1210
N=$1
cd "$D/c-$N"
S=$(perl -MTime::HiRes=time -e 'printf "%.3f", time')
npx -y pnpm@10 vitest run tests/sdk-smoke.test.ts --maxWorkers=4 --reporter=json --outputFile="$D/out/smoke-$N.json" > "$D/out/smoke-$N.log" 2>&1
RC=$?
E=$(perl -MTime::HiRes=time -e 'printf "%.3f", time')
node -e '
const r=require(process.argv[1]);
const f=r.testResults.flatMap(t=>t.assertionResults).filter(a=>a.status!=="passed").map(a=>a.title);
console.log(process.argv[2],"rc",process.argv[3],"pass",r.numPassedTests,"/",r.numTotalTests,"wall_s",process.argv[4],"failed:",JSON.stringify(f));
' "$D/out/smoke-$N.json" "$N" "$RC" "$(echo "$E - $S" | bc)"
