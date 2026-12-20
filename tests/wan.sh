#!/bin/bash
# Run as root on a disposable Linux lab host. Only the hub gets impaired.
set -euo pipefail
binary=${1:?binary path}
loss=${2:?loss percentage}
exec unshare --net bash -euc '
  ip link set lo up mtu 1500
  ethtool -K lo tso off gso off gro off
  tc qdisc add dev lo root handle 1: prio
  tc qdisc add dev lo parent 1:3 handle 30: netem limit 8192 delay 80ms loss random "$2%" seed "$6"
  for field in src_port dst_port; do
    tc filter add dev lo protocol ip parent 1: prio 1 flower ip_proto tcp "$field" 18443 flowid 1:3
  done
  echo "RTT 160ms loss $2% pool $4 users $5 seed $6"
  runuser -u "$3" -- python3 -u tests/wan.py "$1" "$4" "$5"
  tc -s qdisc show dev lo | grep -A1 netem
' bash "$binary" "$loss" "${SUDO_USER:-nobody}" "${3:-1}" "${4:-1}" "${5:-42}"
