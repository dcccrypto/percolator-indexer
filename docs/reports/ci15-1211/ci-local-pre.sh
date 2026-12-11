#!/bin/bash
# ci.yml build-and-test steps before `pnpm test` (no suite, no lock needed).
set -u; N=10
cd /Users/khubair/agent-work/wt/J-20261211-IDX-REPORT-CI15MINTIMEOUT
echo "head $(git rev-parse HEAD) start $(date -u +%FT%TZ) load: $(uptime)"
step() { N=$((N+1)); local s=$(date +%s); "$@" > "/tmp/ci15/step-$N.log" 2>&1; local rc=$?; echo "STEP $* rc=$rc secs=$(( $(date +%s) - s ))"; }
rm -rf node_modules dist
step npx -y pnpm@10 install --frozen-lockfile
step npx -y pnpm@10 audit --audit-level=high
step npx -y pnpm@10 build
echo "end $(date -u +%FT%TZ) load: $(uptime)"
