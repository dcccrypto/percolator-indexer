#!/bin/bash
# ci.yml `pnpm test` step, at the repo's mandated 4 workers and at GitHub's default 3 workers.
set -u; N=20
cd /Users/khubair/agent-work/wt/J-20261211-IDX-REPORT-CI15MINTIMEOUT
echo "head $(git rev-parse HEAD) start $(date -u +%FT%TZ) load: $(uptime)"
step() { N=$((N+1)); local s=$(date +%s); "$@" > "/tmp/ci15/step-$N.log" 2>&1; local rc=$?; echo "STEP $* rc=$rc secs=$(( $(date +%s) - s )) load: $(uptime | sed 's/.*averages: //')"; }
step npx -y pnpm@10 test --maxWorkers=4
step npx -y pnpm@10 test --maxWorkers=3
echo "end $(date -u +%FT%TZ) load: $(uptime)"
