#!/bin/bash
# usage: run.sh <worktree> <out.json> [NEG=0|1]
# Runs /tmp/idx-diffref2/diffref2.test.ts (copy kept here as diffref2.test.ts) on the fresh 5NGg pull + the Dec-9 5NGg cache.
H=$HOME/agent-worker/reports/IDX-DIFF-REPORT-TXPARSERREFDEVNET
mkdir -p /tmp/idx-diffref2 && cp $H/diffref2.test.ts $H/vitest.config.mts /tmp/idx-diffref2/
cd "$1" || exit 2
DIFFREF_NEG=${3:-0} DIFFREF_WT=$PWD DIFFREF_WRAPPER=5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe \
DIFFREF_DIRS=$H/data/tx:$HOME/agent-worker/reports/IDX-REPORT-V22LIQUIDATIONSIGNAL/data/tx DIFFREF_OUT=$2 \
NETWORK=devnet PROGRAM_ID=5NGgnU2j315Ci2tso8VJDEthaVExuiKG3tn4xnur28xe \
./node_modules/.bin/vitest run --root . --config /tmp/idx-diffref2/vitest.config.mts --maxWorkers=4 /tmp/idx-diffref2/diffref2.test.ts 2>&1 | grep -E "Test Files|Tests |FAIL|Error|expected|AssertionError" | head
