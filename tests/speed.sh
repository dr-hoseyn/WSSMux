#!/bin/bash
# sudo bash tests/speed.sh BINARY ONE_WAY_MS LOSS_PERCENT SEED USERS BLOCKS ROUNDS
set -euo pipefail
[[ $# == 7 ]]
exec unshare --net bash --noprofile --norc -euc '
  ip link set lo up
  if [[ $2 != 0 || $3 != 0 ]]; then
    ip link set lo mtu 1500
    ethtool -K lo tso off gso off gro off
    tc qdisc add dev lo root handle 1: prio
    tc qdisc add dev lo parent 1:3 handle 30: netem limit 8192 delay "${2}ms" loss random "$3%" seed "$4"
    for field in src_port dst_port; do
      tc filter add dev lo protocol ip parent 1: prio 1 flower ip_proto tcp "$field" 18443 flowid 1:3
    done
  fi
  echo "binary $1 delay $2 loss $3 seed $4"
  export WSSMUX_POOL="$9" WSSMUX_STRIPE="${10}" WSSMUX_WAN_PROFILE="${11}"
  runuser -u "$8" -- python3 -u tests/speed.py "$1" "$5" "$6" "$7"
  tc -s qdisc show dev lo
' bash "$@" "${SUDO_USER:-nobody}" "${WSSMUX_POOL:-1}" "${WSSMUX_STRIPE:-0}" "${WSSMUX_WAN_PROFILE:-0}"
