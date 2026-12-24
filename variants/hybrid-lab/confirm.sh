#!/bin/bash
set -eu
export OFF=off ISOLATE=1 Q=${2:-fq}
candidate=${1:-22pifeC-W448-R}
case "$candidate" in
  22pifeaB-W448|22pifeaB-W256-T1024|22pifeaB-W448-R|22pifeaB-W448-T1024-R|22pifeC-W448-R|22pife-W448-R) ;;
  *) echo "Choose a queue candidate distinct from the original Hybrid" >&2; exit 1 ;;
esac
for loss in 0 0.1 0.5 1;do
  d=15
  if [ "$loss" = 0 ];then d=60;fi
  for i in 0 1;do
    if [ "$i" = 0 ];then set -- 22Nc 22pifeaB "$candidate";else set -- "$candidate" 22pifeaB 22Nc;fi
    REP=$((411+i)) LOSSES=$loss bash launch.sh "v$i-$loss" "$d" "$@"
  done
done
