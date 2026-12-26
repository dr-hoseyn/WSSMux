#!/bin/bash
set -euo pipefail
binary=$1
pool=$2
loss=$3
seed=$4
arm=$5
exec unshare --net bash --noprofile --norc -euc '
  ip link set lo up mtu 1500
  ethtool -K lo tso off gso off gro off
  tc qdisc add dev lo root handle 1: prio
  tc qdisc add dev lo parent 1:3 handle 30: netem limit 8192 delay 80ms loss random "$3%" seed "$4"
  for field in src_port dst_port; do
    tc filter add dev lo protocol ip parent 1: prio 1 flower ip_proto tcp "$field" 18443 flowid 1:3
  done
  runuser -u "$6" -- python3 -B -u tests/pr99_wan.py "$1" "$2" "$3" "$4" "$5"
  tc -s qdisc show dev lo
' bash "$binary" "$pool" "$loss" "$seed" "$arm" "${SUDO_USER:?run through sudo}"
