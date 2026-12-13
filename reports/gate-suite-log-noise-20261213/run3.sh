#!/bin/bash
# 3 full-suite runs in one lock hold; each run's output to /tmp/gsn/local-runN.log
cd /Users/khubair/agent-work/wt/J-20261213-IDX-REPORT-GATESUITESTMTTIMEOUTNOISE || exit 1
for n in 1 2 3; do
  start=$(date +%s)
  npx vitest run --maxWorkers=4 --reporter=default > /tmp/gsn/local-run$n.log 2>&1
  echo "run $n exit $? wall $(( $(date +%s) - start ))s load $(sysctl -n vm.loadavg)" >> /tmp/gsn/runs.txt
done
