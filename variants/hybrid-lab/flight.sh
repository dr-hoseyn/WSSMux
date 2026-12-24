#!/bin/bash
set -eu
export OFF=off ISOLATE=1 Q=fq REP=401
base=22pifeaB
bash launch.sh scanK 12 "$base-K320" "$base-K384" "$base-K448" "$base-K512" "$base-W256-T1024" "$base-W256-T1536"
