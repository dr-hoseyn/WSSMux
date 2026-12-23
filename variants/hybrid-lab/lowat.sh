#!/bin/bash
set -eu
export OFF=off ISOLATE=1 REP=301
for q in low16 low64 low256;do
  Q=$q bash launch.sh scan-$q 12 22pife
done
