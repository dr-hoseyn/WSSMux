#!/bin/bash
set -euo pipefail
binary=$(realpath "$1")
mode=$2
loss=$3
seed=$4
sessions=$5
exec unshare --net bash -euc '
  ip link set lo up
  ip link set lo mtu 1500
  ethtool -K lo tso off gso off gro off
  tc qdisc add dev lo root handle 1: prio
  if ! tc qdisc add dev lo parent 1:3 handle 30: netem limit 8192 delay 30ms loss random "$3%" seed "$4" rate 200mbit; then
      echo "Seeded netem unavailable; using unseeded random loss"
      tc qdisc add dev lo parent 1:3 handle 30: netem limit 8192 delay 30ms loss random "$3%" rate 200mbit
  fi
  tc qdisc show dev lo
  for field in src_port dst_port; do
      tc filter add dev lo protocol ip parent 1: prio 1 flower ip_proto tcp "$field" 18443 flowid 1:3
  done
  runuser -u "$5" -- python3 -u tests/adaptive_bench.py "$1" "$2" "$6"
  tc -s qdisc show dev lo
' bash "$binary" "$mode" "$loss" "$seed" "${SUDO_USER:-nobody}" "$sessions"
