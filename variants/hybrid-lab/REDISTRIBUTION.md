# Sharing bandwidth on six pinned WAN carriers

The two interactive carriers keep their assignments throughout the trial. Modes 5 and 6 use the same release binaries, service, backend, four bulk users and two echo carriers as the [previous pinned 6+2 controller](PINNING.md). They change the application rate and the six per-socket pacing ceilings from Python. They redistribute pacing capacity. They cannot transfer ordered data from a stalled connection to a different stream.

## Controller

The server includes the six pinned sender ports in the first user's existing 64-byte echo request. The controller checks that they remain distinct, present and stable. The sender samples ACK progress and queue pressure every 500 ms. Two alternating equal-length stripe runs need similar service rates, so both sockets of each pair get the same ceiling. The remaining two users have one socket each.

For each socket the stress input is capped at one and uses the existing pressure score divided by three. Slow ACK progress plus more than 128 KiB unsent also scores one. Slow means below 72% of the nominal user rate on a single path or 36% on a paired path. The current observation and previous estimate have equal weight. Each pair takes the higher of its two scores. Capacity deducted from stressed groups goes to the least stressed groups below 0.35, subject to ceilings. The remainder stays unused. The aggregate cap is a maximum, not a predicted goodput. Users retain a common application limit.

* **A, prefix 5** sets a nominal per-user budget up to 320 Mbps (285 on missing or high echo feedback), with 30 Mbps of application headroom. It withdraws up to 18% per group and permits recipients up to 360 Mbps.
* **B, prefix 6** leaves more room for alternating bursts and retransmits. Each pair starts at 460 Mbps total and each single at 330. It withdraws up to 10% and permits up to 40 Mbps above the starting allocation. The sum is bounded by 1580 Mbps. The separate per-user application limit follows the original adaptive controller with a 15 Mbps increase for feedback below 112 ms, capped at 315 Mbps. This profile was introduced after observing the first low-throughput trial of A.

Two interactive ports, congestion control, TLS and stripe framing remain unchanged. No production code is modified. Both peers require the pinned lab settings. These profiles assume four persistent downloads. A lost flow reduces the validity of the comparison. The controller does not repair broken connections.

## Results

[Complete trial data](results/share.csv) includes per-user rates, echo counts and error counts. In the 60-second comparisons without added loss, both profiles raised the minimum one-second rate relative to the previous 6+2 controller. Only A improved the mean. The observed minima are single-run statistics.

| Group | Profile | Mean Mbps | Min 1s | Min rolling 5s | Seconds >900 | Cores incl. drivers | Echo p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | Stock | 654.70 | 408.94 | 519.78 | 2 | 1.29 | 402.32 |
| A | Previous | 689.96 | 346.55 | 452.88 | 4 | 1.52 | 229.87 |
| A | Shared | 728.28 | 542.11 | 656.30 | 0 | 1.59 | 232.13 |
| B | Stock | 650.96 | 398.98 | 550.92 | 1 | 1.32 | 404.60 |
| B | Previous | 701.24 | 362.28 | 462.42 | 3 | 1.54 | 287.57 |
| B | Extra headroom | 674.06 | 472.38 | 580.18 | 1 | 1.44 | 286.29 |

In the short matrix B outperformed its previous-controller reference by 25.5% at 0.1% added loss and 18.4% at 1%. It lost 15.2% at 0.5%, with a 296.75 Mbps minimum. B's p99 was lower than stock in all four cases, but without injected loss it reached 306.52 ms versus 219.82 ms for the previous controller. A's p99 without added loss was 97.16% higher than stock in the short matrix. Absolute and relative results both matter on this variable path.

In the two 60-second WAN comparisons, sharing pacing capacity raised one-second minima from 347 to 542 Mbps and from 362 to 472 Mbps versus the previous pinned 6+2 controller. Mean goodput rose 5.6% in A and fell 3.9% in B. Neither sustained 900 Mbps. Keep the existing 6+2 baseline for further testing. No production changes are proposed.

All 20 carrier layouts passed the mapping audit. Across 30 runs, the drivers checked 1,047,938 complete blocks during measurement and recorded 31,569 echo responses. One previous-controller trial at 0.1% added loss in A had a sender timeout. Its result is retained and excluded from clean comparisons. No payload mismatch was observed.

## Reproduction

Follow [the pinned lab procedure](PINNING.md) with redistribute.py on the sender. Start each command at a fresh future epoch T shared by both hosts, one case group at a time. No tunnel restart is required between groups. The server writes side 0 and the client side 1.

```sh
export WAN_PIN=1 WAN_CHECK=1 WAN_BALANCED=1
python3 wan_units.py "$ROLE"
python3 wan.py "$ROLE" "$T" 20 5040 3040 0040 3041 0041 5041 0045 5045 3045 304x 504x 004x > "share$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 60 0040 3040 5040 > "sharelong$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 60 6040 3040 0040 > "reserve60$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 20 004x 604x 304x 3045 6045 0045 6041 0041 3041 0040 3040 6040 > "reserve20$SIDE.jsonl"
python3 wan_units.py "$ROLE" stop
# Gather both sides and use only this experiment's server log.
grep '^LABMAP ' lanes.log > sharemap.txt
python3 verify_lanes.py sharemap.txt share1.jsonl sharelong1.jsonl reserve601.jsonl reserve201.jsonl
python3 wan_summary.py share sharelong reserve60 reserve20 > share.csv
```

Prefix 0 denotes stock and 3 denotes the previous fixed 6+2 layout with independent socket ceilings. Suffixes 0, 1, 5 and x denote 0%, 0.1%, 0.5% and 1% random kernel drops on the lab tunnel in both directions. Each run has four seconds of warm-up. CPU includes the load drivers and both tunnel endpoints. The gate requires every non-overlapping one-second bin above 900 Mbps, mean CPU under four cores, no recorded errors and echo p99 at most 110% of the corresponding stock result in the same group. The trials are sequential on a live WAN with changing background conditions. The order is reversed between the two profiles. Each loss setting was measured only once per profile in each matrix.
