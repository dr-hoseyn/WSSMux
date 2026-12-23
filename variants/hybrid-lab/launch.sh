#!/bin/bash
set -eu
umask 077
test -f LAB_ONLY || { echo "Run prepare.sh first and enter its output directory" >&2; exit 1; }
test -z "${PYTHONOPTIMIZE:-}" || { echo "Python assertions must be enabled" >&2; exit 1; }
name=$1; duration=$2; shift 2
mkdir -p cpu
for mode in "$@"; do
 d="${name}_$mode"
 mkdir "$d"
 cp capacity.py bench.py controller.py lab.py "$d/"
 (cd "$d"; taskset -c 0-7 unshare -n python3 -B bench.py "$mode" "$duration" ${LOSSES:-0} > "../cpu/$d.jsonl" 2> "../$d.err")
 python3 -B stats.py "cpu/$d.jsonl"
done
