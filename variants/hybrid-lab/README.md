# Hybrid striping lab for WSSMux v0.5.0

This lab applies a patch to a temporary archive of [v0.5.0](https://github.com/dr-hoseyn/WSSMux/commit/4e5e4b0515e4b5a9abe8d3a630eb551524f6e32a). Production builds and defaults are unchanged. Both endpoints must use the same test mode. Never deploy the lab binary with ordinary peers.

## What changed

Version 0.5.0 passes the replay header and up to two payload slices to WebSocket framing through `Replay::parts` and `Writer::send_parts`. We removed the old in-place framing experiment and retained the release's replay accounting and write budget. The experimental scheduler uses a fixed assignment for the six test clients. It overrides normal carrier selection for those clients.

* `22Nc` runs unmodified v0.5.0 with both striping options off. This is the reference for p99.
* `22Ic` runs the same unmodified binary with both striping options on.
* `22pifeaB` runs Hybrid. Three downloads use two carriers each, a fourth uses one and both echo clients share the eighth. The harness identifies interactive clients by loopback address. Each endpoint has two pinned Tokio workers with an event interval of four. The external controller samples queue pressure and echo delay and updates a rate file. Stripe runs alternate after 130,976 bytes (4 × 32,744). The post-handshake TLS output limit is 128 KiB.

## Selection and validation

The ten 12-second screening trials used a separate seed. Hybrid `22pife` uses 65,536-byte stripe runs and a 64 KiB TLS output limit. Suffixes C, h and a select 65,488, 131,072 and 130,976 bytes. B doubles the TLS limit. The `low16`, `low64` and `low256` trials set tcp_notsent_lowat in KiB in the isolated download sender namespace. Of the two Hybrid modes near 845 Mbps, aB had the lower CPU cost. Keep the screen separate from the paired comparison.

The confirmation suite runs each of the three modes twice per condition in reverse order with matched seeds. The zero injected loss trials last 60 seconds each and each nonzero loss trial lasts 15 seconds. The acceptance criteria are delivered throughput above 900 Mbps in every five-second window, average combined endpoint CPU below four cores and whole-run interactive p99 at most 110% of the paired unstriped reference.

## Results

**The sustained speed target was missed.** Hybrid met the CPU and p99 limits in all eight confirmation runs. Only one of its 42 five-second windows exceeded 900 Mbps. Stock with built-in striping was faster on average at every loss level but exceeded the paired p99 limit in all eight runs.

Cells show delivered Mbps and pooled echo p99 in milliseconds. The last column is mean Hybrid CPU across both endpoints.

| Injected loss | Stock, stripe off | Stock, stripe on | Hybrid | Hybrid cores |
|---|---:|---:|---:|---:|
| 0% | 818 / 266 | 851 / 425 | 845 / 141 | 2.50 |
| 0.1% | 819 / 135 | 864 / 389 | 839 / 148 | 2.52 |
| 0.5% | 772 / 267 | 843 / 460 | 827 / 127 | 2.50 |
| 1% | 748 / 267 | 837 / 441 | 815 / 121 | 2.47 |

Without injected loss, Hybrid improved goodput by 3.3% over unstriped stock and reduced p99 by 46.9%. Average CPU increased from 2.42 to 2.50 cores and peak sampled combined RSS rose from 52 to 81 MiB. The slowest Hybrid window delivered 803 Mbps. The gap to 900 remains substantial, so keep this configuration experimental.

At 0.1% loss the paired p99 increases were 7.43% and 8.02%. Pooling the samples before computing the two percentiles gives a 9.66% increase. Two short runs provide limited evidence for that margin.

All three modes used BBR on eight data carriers. Both endpoints and a netem router ran on one eight-vCPU Linux VM in separate network namespaces. The router imposed 1 Gbps per direction, 10 ms one-way delay, independent loss and a 3,000-packet queue. GSO, TSO and GRO were disabled. FQ ran on the download sender. Even without injected loss the router dropped packets under load. This is a download test with simulated network conditions. WAN performance, uploads, long sessions and failure recovery need separate validation.

CPU includes process user and system time for both endpoints. It excludes the external controller, generator and unrelated network processing. The generator verifies each complete 64 KiB block including stream and sequence. Two closed-loop echo clients measure completed round trips. Long stalls can reduce the sample count. The pass criterion uses each run's own paired stock p99.

## Reproduce

Use a disposable Linux VM with CPUs 0-7, BBR available, Python 3.12+, Rust 1.100.1, a C toolchain, Git, Bash, iproute2, ethtool, util-linux and OpenSSL. Use a full clone containing the pinned commit. Build as an ordinary user. The network tests need root privileges in that dedicated environment. Review the scripts before running them. Keep Python assertions enabled.

```bash
lab=$(bash variants/hybrid-lab/prepare.sh) || exit 1
cd "$lab" || exit 1
sudo bash screen.sh
sudo bash lowat.sh
sudo bash confirm.sh 22pifeaB fq
sudo bash -c 'cp cpu/*.jsonl .'
sudo python3 -B analyze.py
```

The scripts create temporary namespaces, keys, logs and measurement files. Keep the output directory private. Run the sequence once per fresh directory. Run `bash variants/hybrid-lab/prepare.sh --check` to apply the patch in a temporary archive without building or running the benchmark.

The checked-in [summary](results/summary.csv), [paired runs](results/runs.csv), [screening](results/screen.csv) and [windows](results/windows.csv) contain metrics only. The optional cap and flow scripts are separate exploratory tests excluded from the v0.5.0 measurements.

`min5` is the minimum five-second rate. `cores_GiB` is CPU seconds per delivered GiB. `qdrops` counts sender queue drops and `drops` counts router drops in the download direction. `delta` is the p99 percentage change from stock. `passed` counts runs meeting the mean rate, CPU and p99 limits. `stable` also requires every five-second window to clear the rate target.
