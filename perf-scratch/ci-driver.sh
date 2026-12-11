#!/bin/bash
# Scratch perf driver (J-20261211-IDX-PERF-REPORT-SDKIMPORTCOSTSUITE). Never merged.
# Runs on a GitHub runner via workflow_dispatch of the unchanged ci.yml ("pnpm test").
# For each line "label|config|extra" in perf-scratch/queue.txt: full suite with --maxWorkers=4,
# json + collect reporters, wall/CPU via bash time. Then cold imports (10 runs each).
# Results are printed as "SDKIMP <label> <ext> <chunk#> <base64 gzip chunk>" lines for log scraping.
D=perf-scratch; OUT=/tmp/sdkimp-raw; mkdir -p "$OUT"
echo "host nproc=$(nproc) node=$(node -v) $(uname -a)"
while IFS='|' read -r label cfg extra; do
  [ -z "$label" ] && continue
  echo "start=$(date -u +%FT%TZ) load=$(cut -d' ' -f1-3 /proc/loadavg) pri=ci cfg=$cfg extra=$extra" > "$OUT/$label.meta"
  t0=$(date +%s%3N)
  TIMEFORMAT=$'real %R\nuser %U\nsys %S'
  { time SDKIMP_OUT="$OUT/$label.collect.json" pnpm exec vitest run --config "$cfg" --maxWorkers=4 $extra \
      --reporter=default --reporter=json --outputFile.json="$OUT/$label.json" \
      --reporter=./$D/collect-reporter.mjs --experimental.importDurations.limit=400 > "$OUT/$label.log" 2>&1 ; } 2> "$OUT/$label.time"
  rc=$?
  t1=$(date +%s%3N)
  echo "end=$(date -u +%FT%TZ) load=$(cut -d' ' -f1-3 /proc/loadavg) rc=$rc wall_ms=$((t1-t0))" >> "$OUT/$label.meta"
  echo "$label rc=$rc wall_ms=$((t1-t0))"; tail -6 "$OUT/$label.log"
done < "$D/queue.txt"
if [ -f "$D/cold.on" ]; then
  C="$OUT/cold.txt"; : > "$C"
  echo "# start=$(date -u +%FT%TZ) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "$C"
  for i in $(seq 1 10); do
    for dep in @percolatorct/sdk @percolatorct/shared @solana/web3.js node:path; do
      ms=$(NETWORK=devnet PROGRAM_ID=11111111111111111111111111111111 node --import tsx --input-type=module -e "const t=performance.now(); await import('$dep'); console.log((performance.now()-t).toFixed(1)); process.exit(0)" 2>/dev/null | tail -1)
      echo "$i $dep $ms" >> "$C"
    done
  done
  echo "# end=$(date -u +%FT%TZ) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "$C"
  cat "$C"
fi
for f in "$OUT"/*; do
  b=$(basename "$f"); case "$b" in *.log) continue;; esac
  gzip -9c "$f" | base64 -w 60000 | nl -v0 -w1 -s' ' | sed "s#^#SDKIMP $b #"
done
echo SDKIMP-END
exit 0
