#!/bin/bash
set -eu
export OFF=off ISOLATE=1 REP=301
for q in flow140 flow150 flow170;do
 Q=$q bash launch.sh scan-$q 12 22pifeP
done
