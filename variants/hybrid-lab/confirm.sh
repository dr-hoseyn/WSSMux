#!/bin/bash
set -eu
export OFF=off ISOLATE=1 Q=${2:-fq}
candidate=${1:-22pife}
case "$candidate" in
  22pife|22pifeC|22pifea|22pifeh|22pifeaB) ;;
  *) echo "Use a Hybrid mode from screen.sh" >&2; exit 1 ;;
esac
for loss in 0 0.1 0.5 1;do
  d=15
  if [ "$loss" = 0 ];then d=60;fi
  for i in 0 1;do
    if [ "$i" = 0 ];then set -- 22Nc 22Ic "$candidate";else set -- "$candidate" 22Ic 22Nc;fi
    REP=$((311+i)) LOSSES=$loss bash launch.sh "v$i-$loss" "$d" "$@"
  done
done
