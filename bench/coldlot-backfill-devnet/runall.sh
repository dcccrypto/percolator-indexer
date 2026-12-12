#!/bin/bash
# usage: runall.sh [nameFilter] — every window of out/plan.txt, cold then warm, one fresh process each.
H=$(cd "$(dirname "$0")" && pwd)
while read -r NAME MK CUT N; do
  case "$NAME" in *${1:-}*) ;; *) continue ;; esac
  for MODE in cold warm; do bash "$H/run.sh" "$NAME-$MODE" $MODE $MK $CUT; done
done < "$H/../out/plan.txt"
echo ALLDONE
