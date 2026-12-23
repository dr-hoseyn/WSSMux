# Hybrid striping experiment

This lab targets [d93ef94](https://github.com/dr-hoseyn/WSSMux/commit/d93ef94979953b84208aa0824cbaaf3cde1f6c44). Commit 9a43e62 subsequently changed replay buffering. These measurements do not evaluate the current release. The application build never applies this patch.

The experiment asked whether four concurrent downloads can sustain more than 900 Mbps with combined endpoint CPU below four cores and an interactive p99 no higher than 110% of stock. **Neither Hybrid variant met the throughput target.** Both met the CPU and relative latency limits in all eight paired runs each. Across the two variants, zero of 84 five-second windows exceeded 900 Mbps.

## What changed

* `22Nc` runs the pinned stock source with both striping options off.
* `22pife` pins two Tokio workers per endpoint. Seven data carriers serve three striped downloads and one single-lane download. Two echo clients share the eighth carrier. The harness marks interactive flows by loopback address. The external controller samples queue pressure and echo delay and updates a rate file. Both endpoints must run the same experimental protocol.
* `22pifeP` also reserves 14 bytes ahead of the temporary replay packet. The WebSocket writer puts the header there and masks client data in place, leaving the retained replay bytes intact. This saves one copy. Disconnect recovery with this change remains untested.

The patch includes experimental switches from the worker and batching studies. The confirmation suite uses shared workers, 64 KiB stripe runs and a 64 KiB TLS output limit. The other modes in the screening scripts only explore alternatives. Do not mix the prototype with deployed peers.

## Results

Cells show aggregate delivered Mbps and pooled echo p99 in milliseconds. Each condition ran twice in reverse order with matched seeds. The zero injected loss runs lasted 60 seconds each and each nonzero loss run lasted 15 seconds.

| Injected loss | Stock | Hybrid | Hybrid with in-place framing |
|---|---:|---:|---:|
| 0% | 821 / 260 | 851 / 130 | 846 / 138 |
| 0.1% | 798 / 155 | 838 / 114 | 835 / 110 |
| 0.5% | 755 / 265 | 833 / 118 | 837 / 97 |
| 1% | 708 / 271 | 822 / 112 | 813 / 94 |

With no injected loss the three modes averaged 2.33, 2.59 and 2.58 cores respectively. Hybrid improved throughput by 3.6% over stock at about 11% higher CPU. Removing the copy did not consistently improve throughput or CPU per GiB. Keep the candidate experimental.

All three modes used BBR on eight data carriers. Both endpoints and a netem router ran on one eight-vCPU Linux VM in separate network namespaces. The router imposed 1 Gbps per direction, 10 ms one-way delay, independent loss and a 3,000-packet queue. GSO, TSO and GRO were disabled. FQ ran on the download sender. Even without injected loss the router dropped packets under load. This is a download test with simulated network conditions. WAN performance, uploads, long sessions and failure recovery need separate validation.

CPU includes process user and system time for both endpoints. It excludes the external controller, generator and unrelated network processing. The generator verifies each complete 64 KiB block including stream and sequence. Two closed-loop echo clients measure completed round trips. Long stalls can reduce the sample count. The pass criterion uses each run's own paired stock p99.

The separate [CPU comparison](results/cpu_pair.csv) used the same preliminary binaries before and after the guest gained AES, PCLMULQDQ, SSSE3 and AVX2. In one 20-second pair Hybrid dropped from 3.92 to 2.64 cores while p99 rose from 45 to 133 ms. The reboot and multiple CPU features confound attribution. The later instrumented Hybrid negotiated TLS 1.3 AES-256-GCM. This repository does not change host or guest CPU settings.

## Reproduce

Use a disposable Linux VM with CPUs 0–7, BBR available, Python 3.12+, Rust 1.100.1, a C toolchain, Git, Bash, iproute2, ethtool, util-linux and OpenSSL. Use a full clone containing the pinned commit. Build as an ordinary user. The network tests need root privileges in that dedicated environment. Review the scripts before running them. Keep Python assertions enabled.

```bash
lab=$(bash variants/hybrid-lab/prepare.sh) || exit 1
cd "$lab" || exit 1
sudo bash screen.sh
sudo bash cap.sh
sudo bash flow.sh
sudo bash confirm.sh 22pifeP fq
sudo bash -c 'cp cpu/*.jsonl .'
sudo python3 -B analyze.py
```

The scripts create temporary namespaces, keys, logs and measurement files. Keep the output directory private. Use a fresh directory for each suite. Run `bash variants/hybrid-lab/prepare.sh --check` to apply the patch in a temporary archive without building or running the benchmark.

The checked-in [summary](results/summary.csv), [paired runs](results/runs.csv), [screening](results/screen.csv) and [windows](results/windows.csv) contain metrics only. The screening series used 12-second runs. The cap modes added an aggregate TBF above FQ and flow modes limited individual flows with FQ. The separate CPU pair requires an external VM configuration change and is excluded from the automated suite.

`min5` is the minimum five-second rate. `cores_GiB` is CPU seconds per delivered GiB. `qdrops` counts sender queue drops and `drops` counts router drops in the download direction. `delta` is the p99 percentage change from stock. `passed` counts runs meeting the mean rate, CPU and p99 limits. `stable` also requires every five-second window to clear the rate target.
