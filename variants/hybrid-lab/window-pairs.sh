#!/bin/bash
set -eu
# Complete the two end-point pairs started by recovery.sh, then the
# intermediate loss levels in reverse order. Use the same seeds and duration.
export OFF=off ISOLATE=1 Q=fq REP=421
for loss in 0 1;do
  LOSSES=$loss bash launch.sh scanLoss-$loss 12 22pifeC-W448-R
done
for loss in 0.1 0.5;do
  LOSSES=$loss bash launch.sh scanLoss-$loss 12 22pifeC-W448-R 22pifeC-R
done
