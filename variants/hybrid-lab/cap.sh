#!/bin/bash
set -eu
export OFF=off ISOLATE=1 REP=301
for q in cap980 cap955 cap930;do
 Q=$q bash launch.sh scan-$q 12 22pife 22pifeP
done
