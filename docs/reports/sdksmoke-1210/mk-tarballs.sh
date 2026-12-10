#!/bin/bash
# Build scratch SDK tarballs from the vendored one: base (repack, no change), t1 (FILL priceE6 offset), t2 (IX tag control).
set -euo pipefail
WT=/Users/khubair/agent-work/wt/J-20261210-IDX-REPORT-SDKSMOKEWORKFLOWCOVER
D=/tmp/sdksmoke-1210
for v in base t1 t2; do
  rm -rf "$D/tb-$v"; mkdir -p "$D/tb-$v"
  tar -xzf "$WT/vendor/percolatorct-sdk-9.0.0-candidate.tgz" -C "$D/tb-$v"
done
J=package/dist/index.js
# T1: FILL record priceE6 read from o+51 (the quoted price) instead of o+43
perl -0pi -e 's/priceE6: u64\(b, o \+ 43\)/priceE6: u64(b, o + 51)/ or die "t1 no match"' "$D/tb-t1/$J"
# T2 (control): IX_TAG_V22.EvictAndTradeCpi 119 -> 120 (a value the indexer fill path does read)
perl -0pi -e 's/  EvictAndTradeCpi: 119,/  EvictAndTradeCpi: 120,/ or die "t2 no match"' "$D/tb-t2/$J"
for v in base t1 t2; do
  diff <(tar -xOzf "$WT/vendor/percolatorct-sdk-9.0.0-candidate.tgz" $J) "$D/tb-$v/$J" > "$D/out/tamper-$v.diff" || true
  (cd "$D/tb-$v" && tar -czf "$D/sdk-$v.tgz" package)
  echo "$v diff lines: $(grep -c '^[<>]' "$D/out/tamper-$v.diff" || true)  sha1 $(shasum "$D/sdk-$v.tgz" | cut -c1-12)"
done
