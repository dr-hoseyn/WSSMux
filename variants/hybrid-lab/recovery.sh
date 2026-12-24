#!/bin/bash
set -eu
export OFF=off ISOLATE=1 Q=fq REP=421
for loss in 0 1;do
  LOSSES=$loss bash launch.sh scanLoss-$loss 12 22pifeC-R 22pifeC-W768-R 22pifeC-W1024-R
done
