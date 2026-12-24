#!/bin/bash
set -eu
export OFF=off ISOLATE=1 Q=fq REP=401
base=22pifeaB
bash launch.sh scanQ 12 "$base" "$base-W512" "$base-T512" "$base-W640" "$base-T640" "$base-W768" "$base-T768" "$base-W896" "$base-T896"
bash launch.sh scanW 12 "$base-W256" "$base-W320" "$base-W384" "$base-W448"
