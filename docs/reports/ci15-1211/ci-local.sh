#!/bin/bash
# Replays ci.yml build-and-test steps on a clean worktree; times each step.
set -u; N=0
cd /Users/khubair/agent-work/wt/J-20261211-IDX-REPORT-CI15MINTIMEOUT
echo "head $(git rev-parse HEAD) start $(date -u +%FT%TZ) load: $(uptime)"
step() { N=$((N+1)); local s=$(date +%s); "$@" > "/tmp/ci15/step-$N.log" 2>&1; local rc=$?; echo "STEP $* rc=$rc secs=$(( $(date +%s) - s ))"; }
step npx -y pnpm@10 install --frozen-lockfile
step npx -y pnpm@10 audit --audit-level=high
step npx -y pnpm@10 build
step npx -y pnpm@10 test --maxWorkers=4
step npx -y pnpm@10 test --maxWorkers=3
echo "end $(date -u +%FT%TZ) load: $(uptime)"
