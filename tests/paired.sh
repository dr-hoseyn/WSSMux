#!/bin/bash
set -euo pipefail
loss=$1
mkdir trials
tc -V
if ! tc qdisc add dev lo root netem help 2>&1 | grep -qw seed; then
    echo "No netem seed support in this iproute2"
    sed -i 's/ seed "$4"$//' tests/speed.sh
fi
run() {
    local tag=$1 i=$2 delay=$3 users=$4 blocks=$5 rounds=$6
    local name="$tag-$i"
    mkdir -p "trials/$name/fixtures"
    cp -r tests "trials/$name/"
    cp -r fixtures/pki "trials/$name/fixtures/"
    (cd "trials/$name" && sudo bash tests/speed.sh "../../pair/$tag" "$delay" "$loss" "$i" "$users" "$blocks" "$rounds") > "trials/$name.log" 2>&1 || { tail "trials/$name.log"; return 1; }
    echo "$name complete"
}
for i in {81..92}; do
    order="before after"
    if ((i%2 == 0)); then order="after before"; fi
    for tag in $order; do
        if ((loss == 0)); then
            run "$tag" "$i" 10 4 64 4
        else
            run "$tag" "$i" 80 1 2 3 &
            pids+=("$!")
        fi
    done
done
for pid in "${pids[@]}"; do wait "$pid"; done
