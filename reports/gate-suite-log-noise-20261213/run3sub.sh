#!/bin/bash
# Fallback when the full-suite lock is unavailable: the 28 test files that emit ERROR/WARN lines, 3 runs.
cd /Users/khubair/agent-work/wt/J-20261213-IDX-REPORT-GATESUITESTMTTIMEOUTNOISE || exit 1
FILES=$(head -1 /tmp/gsn/emitting.txt)
for n in 1 2 3; do
  start=$(date +%s)
  npx vitest run --maxWorkers=4 --reporter=default $FILES > /tmp/gsn/sub-run$n.log 2>&1
  echo "sub run $n exit $? wall $(( $(date +%s) - start ))s load $(sysctl -n vm.loadavg)" >> /tmp/gsn/runs.txt
done
