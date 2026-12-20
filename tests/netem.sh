#!/bin/bash
# Keep the impairment inside an otherwise empty Linux network namespace.
set -euo pipefail
sudo unshare --net bash -euc '
  ip link set lo up
  tc qdisc add dev lo root netem delay 5ms 2ms loss random 1%
  tc qdisc show dev lo
  exec sudo -u "$1" -- python3 -u tests/lab.py
' bash "$(id -un)"
