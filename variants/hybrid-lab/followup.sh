#!/bin/bash
set -eu
# Reuse both confirmation seeds and durations. This is a later block, so
# comparisons to stock can be affected by changes in host load.
export OFF=off ISOLATE=1 Q=fq
for i in 0 1;do
  if [ "$i" = 0 ];then set -- 0 0.1 0.5 1;else set -- 1 0.5 0.1 0;fi
  for loss;do
    d=15
    if [ "$loss" = 0 ];then d=60;fi
    REP=$((411+i)) LOSSES=$loss bash launch.sh "v$i-$loss" "$d" 22pifeC-W1024-R
  done
done
