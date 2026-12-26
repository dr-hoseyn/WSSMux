#!/usr/bin/env bash
# Run on a disposable Linux runner. Only the hub sees packet impairment.
set -euo pipefail
rtt=${1:?round trip milliseconds}
[[ "$rtt" =~ ^(50|100|200)$ ]]
protocol=${2:-wssmux}
[[ "$protocol" =~ ^(wssmux|wsmux)$ ]]
sudo unshare --net bash -euc '
    ip link set lo up mtu 1500
    ethtool -K lo tso off gso off gro off
    failed=0
    for loss in {0..10}; do
        echo "PROFILE protocol=$3 rtt=$1 loss=$loss"
        coproc PEERS { runuser -u "$2" -- python3 -B -u tests/resume_stress.py wan "$loss" "$3"; }
        pid=$PEERS_PID
        exec 3<&"${PEERS[0]}" 4>&"${PEERS[1]}"
        while read -r line <&3; do
            [[ "$line" != READY ]] || break
        done
        [[ "$line" == READY ]] || exit 1
        tc qdisc add dev lo root handle 1: prio
        tc qdisc add dev lo parent 1:3 handle 30: netem limit 8192 delay "$(($1 / 2))ms" loss random "$loss%" seed "$((1000 + $1 + loss))"
        for field in src_port dst_port; do
            tc filter add dev lo protocol ip parent 1: prio 1 flower ip_proto tcp "$field" 18443 flowid 1:3
        done
        echo go >&4
        cat <&3
        wait "$pid" || failed=1
        tc -s qdisc show dev lo | grep -A1 netem
        tc qdisc del dev lo root
        exec 3<&- 4>&-
    done
    exit "$failed"
' bash "$rtt" "$(id -un)" "$protocol"
