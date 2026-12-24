#!/bin/bash
set -eu
test "$(readlink /proc/self/ns/mnt)" != "$(readlink /proc/1/ns/mnt)"
echo 'reno cubic' > "available.$$"
mount --bind "available.$$" /proc/sys/net/ipv4/tcp_available_congestion_control
exec "$@"
