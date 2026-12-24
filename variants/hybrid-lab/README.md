# Hybrid striping lab for WSSMux v0.5.0

This lab applies a patch to a temporary archive of [v0.5.0](https://github.com/dr-hoseyn/WSSMux/commit/4e5e4b0515e4b5a9abe8d3a630eb551524f6e32a). Production builds and defaults are unchanged. Both endpoints must use the same test mode. Never deploy the lab binary with ordinary peers.

## Two-host WAN experiments

The [path diagnostic](PATH.md) compares raw BBR and CUBIC with mixed direct and tunneled workloads. A separate [WS versus WSS measurement](WS-COST.md) evaluates transport and replay costs in temporary builds. Only the reports and measurements are included.

The [bandwidth redistribution experiment](REDISTRIBUTION.md) keeps both echo carriers isolated and adjusts group pacing ceilings on six pinned bulk carriers. [Trial results](results/share.csv) compare both variants with stock and the previous 6+2 controller.

The [pinned carrier follow-up](PINNING.md) reserves distinct paths and sends the pair role explicitly. [Trial results](results/pin.csv) include a reordered admission test with flow-tagged data.

The [automatic 7+1 and 6+2 experiment](SWITCHING.md) moves interactive requests after draining the third companion. [Run-level results](results/auto.csv) include transition counts and the strict one-second gate.

The [6+2 follow-up](LANES.md) tests independent carrier limits alone and together with active-user pacing. [Full trial data](results/lanes.csv) includes one-second minima, per-user delivery and CPU including the load driver.

See [WAN.md](WAN.md) for active download counting, per-carrier congestion signals, paired WAN trials and [results](results/wan.csv). The WAN tests use a separate uncapped path and a one-second stability gate. The original single-VM netem experiments below keep their five-second gate.

## Comparing queue controls

All runs use the release Replay and WebSocket framing paths. The endpoint builds differ only in the isolated lab. See the [earlier measurements](https://github.com/dr-hoseyn/WSSMux/tree/0f639ee670ad35c01213dac08570043b4ae524a7/variants/hybrid-lab) for the comparison with built-in striping.

* `22Nc` runs the unmodified binary with both striping options off. This is the p99 reference.
* `22pifeaB` runs the previous Hybrid controller with 130,976-byte stripe runs and a 128 KiB TLS output limit.
* `22pifeC-W448-R` uses 65,488-byte runs and the 64 KiB TLS limit. The isolated download receiver requests a 448 KiB TCP window route metric. The external controller paces at a nominal 280 Mbps per download when interactive delay exceeds 110 ms or when delay exceeds 75 ms and queued bytes exceed 16 MB. It uses the larger of recent p90 and oldest pending probe age. Three samples below 65 ms release pacing. The aggregate send queue includes unacknowledged and unsent bytes, so backlog alone does not trigger a slowdown.

Both Hybrid modes pin two Tokio workers per endpoint and use a four-turn event interval. Three downloads use two carriers each, a fourth uses one and both echo clients share the eighth. The scheduler overrides release carrier selection for these clients and identifies interactive traffic by a lab loopback address. The rate file and address classification are experimental. The route change applies inside a disposable namespace and requires no persistent host change.

## Selection and validation

The 23 screening trials lasted 12 seconds each. T requests a sender SO_SNDBUF in KiB on authenticated data sockets. The harness verifies Linux's doubled readback. W sets the receiver route window in KiB. K requests a locked congestion window in segments on the sender route. R selects the latency guard. The C and aB modes also differ in TLS output limit and stripe size. The unsuffixed 22pife uses 65,536-byte runs.

The observed TCP state matters. W256 through W448 all had the same sampled maximum advertised window (524,280 bytes). The K trials showed congestion windows above the requested limits. Do not treat K as a verified clamp. With no window setting, T512 reduced p99 at the expense of throughput. The selected guard configuration had the highest observed screen average and a five-second minimum of 864 Mbps. A 12-second trial has only two full windows. The screen cannot distinguish a sub-Mbps lead from noise.

The 24 confirmation trials use different seeds from the screen. Each of the three modes ran twice per condition in reverse order with matched seeds. The zero injected loss trials lasted 60 seconds each and each nonzero loss trial lasted 15 seconds. The acceptance criteria are delivered throughput above 900 Mbps in every five-second window, average combined endpoint CPU below four cores and whole-run interactive p99 at most 110% of the paired unstriped reference.

## Results

**The candidate did not sustain 900 Mbps.** It met the four-core and relative p99 limits in all eight confirmation runs. Only three of its 42 five-second windows exceeded 900 Mbps, all in the first no-loss trial. The previous Hybrid missed the paired latency criterion once at 0.1% injected loss, even though its pooled p99 was within 10%.

Cells show delivered Mbps and pooled echo p99 in milliseconds. The final column is mean CPU in cores for the candidate.

| Injected loss | Stock | Previous Hybrid | C-W448-R | CPU |
|---|---:|---:|---:|---:|
| 0% | 831 / 261 | 852 / 149 | 879 / 87 | 2.60 |
| 0.1% | 812 / 141 | 852 / 142 | 754 / 65 | 2.44 |
| 0.5% | 794 / 271 | 850 / 122 | 613 / 59 | 2.01 |
| 1% | 769 / 269 | 831 / 109 | 581 / 62 | 1.91 |

### Where throughput went

Across two 60-second runs without injected loss the previous Hybrid recorded 202,561 router drops and 312,280 sender TCP retransmissions. The candidate recorded zero router drops and 9,479 retransmissions. Sender FQ recorded zero drops in both modes. The mean socket send queue grew from 12.0 to 16.2 MiB. A smaller advertised window can keep more bytes waiting on the sender. High local queue depth alone did not identify congestion at the router.

The candidate increased goodput by 3.1% over the previous Hybrid and reduced pooled p99 by 41.6%. Average CPU increased from 2.46 to 2.60 cores, CPU seconds per GiB from 24.82 to 25.42 and peak sampled RSS from 79 to 89 MiB. The slowest download fell from 163 to 136 Mbps. The router accounted for 925 Mbps including headers and retransmissions. At the observed payload ratio, 900 Mbps delivered would require roughly 947 Mbps through that counter. This does not isolate a particular kernel scheduler or quantify a physical NIC limit.

At 1% loss the candidate used fewer cores largely because it delivered fewer bytes. It needed 28.29 CPU seconds per GiB versus 25.22 for the previous Hybrid. Keep the receiver limit opt-in for controlled experiments. It is a poor general default for variable-loss links.

### Window sensitivity

Twelve additional 12-second trials used a separate seed. With the same compact runs, TLS limit and latency guard, removing the receiver route metric changed throughput as follows. Each cell represents one run.

| Injected loss | W448 Mbps | No route metric Mbps |
|---|---:|---:|
| 0% | 874 | 861 |
| 0.1% | 747 | 852 |
| 0.5% | 612 | 827 |
| 1% | 574 | 791 |

These pairs implicate the narrow receive window in the loss regression. Limiting outstanding data can leave too little headroom during recovery. The confirmation comparison alone cannot isolate this effect because stripe size, TLS limit and controller also changed.

The W1024 metric looked promising at 1% in the screen, so we ran eight follow-up trials with the confirmation seeds and durations. This later block was not interleaved with stock. Changes in host load may affect the comparison. W1024 uses the same stripe size, TLS limit and controller as W448.

| Injected loss | W1024 Mbps | Minimum five-second Mbps | p99 ms | Cores |
|---|---:|---:|---:|---:|
| 0% | 854.58 | 802.32 | 116.92 | 2.73 |
| 0.1% | 854.56 | 822.85 | 109.50 | 2.77 |
| 0.5% | 844.74 | 813.97 | 90.79 | 2.63 |
| 1% | 825.68 | 806.67 | 96.07 | 2.62 |

W1024 met the paired latency and CPU limits in eight runs but did not exceed 900 Mbps in any window. It recovered much of the lost throughput while using more CPU than the previous Hybrid. The gains do not justify enabling either setting by default.

All three modes used BBR on eight data carriers. Both endpoints and a netem router ran on one eight-vCPU Linux VM in separate network namespaces. The router imposed 1 Gbps per direction, 10 ms one-way delay, independent loss and a 3,000-packet queue. GSO, TSO and GRO were disabled. FQ ran on the download sender. Even without injected loss the router dropped packets under load. This is a download test with simulated network conditions. WAN performance, uploads, long sessions and failure recovery need separate validation.

CPU includes process user and system time for both endpoints. It excludes the external controller, generator and unrelated network processing. The generator verifies each complete 64 KiB block including stream and sequence. Two closed-loop echo clients measure completed round trips. Long stalls can reduce the sample count. The pass criterion uses each run's own paired stock p99.

## Reproduce

Use a disposable Linux VM with CPUs 0-7, BBR available, Python 3.12+, Rust 1.100.1, a C toolchain, Git, Bash, iproute2, ethtool, util-linux and OpenSSL. Use a full clone containing the pinned commit. Build as an ordinary user. The network tests need root privileges in that dedicated environment. Review the scripts before running them. Keep Python assertions enabled.

```bash
lab=$(bash variants/hybrid-lab/prepare.sh) || exit 1
cd "$lab" || exit 1
python3 -B -m unittest test_guard
sudo bash queues.sh
sudo bash flight.sh
sudo bash guard.sh
sudo bash confirm.sh 22pifeC-W448-R fq
sudo bash recovery.sh
sudo bash window-pairs.sh
sudo bash followup.sh
sudo bash -c 'cp cpu/*.jsonl .'
sudo python3 -B analyze.py
```

The scripts create temporary namespaces, keys, logs and measurement files. Keep the output directory private. Run the sequence once per fresh directory. Run `bash variants/hybrid-lab/prepare.sh --check` to apply the patch in a temporary archive without building or running the benchmark.

The checked-in [summary](results/summary.csv), [paired runs](results/runs.csv), [screening](results/screen.csv) and [windows](results/windows.csv) contain metrics only. The older screen, lowat, cap and flow scripts are excluded from this series.

`min5` is the minimum five-second rate. `cores_GiB` is CPU seconds per delivered GiB. `qdrops` counts sender queue drops and `drops` counts router drops in the download direction. `delta` is the p99 percentage change from stock. `passed` counts runs meeting the mean rate, CPU and p99 limits. `stable` also requires every five-second window to clear the rate target.

`wire_Mbps` is the netem byte counter rate including headers and retransmissions. It is not application throughput. `send_queue_MiB` includes all TCP connections to the lab carrier port. `retrans` is the sender namespace TCP retransmit counter, including local connections. `guard_pct` counts samples with guard pacing active. `slowest_Mbps` is the slowest of the four download rates for a run, time-weighted across repeats.

## Separate diagnostic

The seven-stream threaded Python TCP probe delivered 734 Mbps with default settings and 736 Mbps with W448 in single 20-second trials. It has a different generator, no TLS, no echo clients and no integrity check. These rates cannot establish a capacity ceiling or quantify protocol overhead. To repeat from a fresh lab directory, use a separate directory for each probe.

```bash
for w in 0 458752
do
  mkdir "probe-$w"
  cp direct.py lab.py "probe-$w/"
  (cd "probe-$w" && sudo env Q=fq WINDOW="$w" unshare -n python3 -B direct.py)
done
```
