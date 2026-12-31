#!/bin/bash
set -euo pipefail
loss=$1
count=${2:-1}
if ((loss == 0)); then count=4; fi
mode=${STRIPE_TEST:-false}
profile=${WAN_PROFILE:-false}
if [[ ${WAN9:-false} == true ]]; then
    if [[ $profile == true ]]; then
        echo "Select only one WAN profile" >&2
        exit 2
    fi
    profile=wan9
fi
if [[ $mode == true && $profile != false ]]; then
    echo "Select either forced striping or the WAN preset" >&2
    exit 2
fi
mkdir trials
tc -V
pids=()
run() {
    local tag=$1 i=$2 delay=$3 users=$4 blocks=$5 rounds=$6
    local name="$tag-$i"
    mkdir -p "trials/$name/fixtures"
    cp -r tests "trials/$name/"
    cp -r fixtures/lab-pki "trials/$name/fixtures/"
    (
        cd "trials/$name" || exit 1
        local stripe=0 pool=1 wan=0
        if [[ $mode == true ]]; then
            pool=$((users * 2))
            if [[ $tag == after ]]; then stripe=1; fi
        fi
        if [[ $profile == true ]]; then
            pool=8
            wan=1
        elif [[ $profile == wan9 ]]; then
            pool=24
            wan=wan9
            if [[ ${SERIAL_TRIALS:-false} == true ]]; then wan=wan9-serial; fi
        fi
        sudo WSSMUX_STRIPE="$stripe" WSSMUX_POOL="$pool" WSSMUX_WAN_PROFILE="$wan" bash tests/speed.sh \
            "../../pair/$tag" "$delay" "$loss" "$i" "$users" "$blocks" "$rounds"
    ) > "trials/$name.log" 2>&1 || {
        tail "trials/$name.log"
        return 1
    }
    # Check what the kernel applied, not just the requested arguments.
    local expected="delay ${delay}ms"
    if ((loss)); then expected+=" loss ${loss}%"; fi
    if ! grep -Eq "^qdisc netem .* ${expected} seed ${i}([[:space:]]|$)" "trials/$name.log"; then
        echo "Unexpected netem configuration for $name" >&2
        tail -n 6 "trials/$name.log" >&2
        return 1
    fi
    echo "$name complete"
}
first=${FIRST_SEED:-81}
[[ $first =~ ^[1-9][0-9]{0,7}$ ]] || exit 2
for ((i=first; i<first+12; i++)); do
    order="before after"
    if ((i%2 == 0)); then order="after before"; fi
    for tag in $order; do
        if ((loss == 0)); then
            run "$tag" "$i" 10 "$count" 64 4
        else
            rounds=3
            if [[ $profile != false ]]; then rounds=6; fi
            if [[ ${SERIAL_TRIALS:-false} == true ]]; then
                run "$tag" "$i" 80 "$count" 2 "$rounds"
            else
                run "$tag" "$i" 80 "$count" 2 "$rounds" &
                pids+=("$!")
            fi
        fi
    done
done
for pid in "${pids[@]}"; do wait "$pid"; done
