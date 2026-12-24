# WS and WSS on six pinned data carriers

These are diagnostic results from the same two hosts as the [raw path test](PATH.md). No plaintext option is added to the application or the shared prototype. The scratch build was isolated from user traffic, restricted to the lab peer and a single loopback backend. The WS arm used a disposable test-only bearer and generated payloads. WS exposes the bearer and data in transit, lacks authenticated TLS peer identity and has no TLS channel binding. Do not use this experiment for customer traffic.

The three profiles were selected before each process started. There was no protocol fallback. Every run used the same temporary executable on both hosts, Rust 1.100.1, the release profile with profile-alloc and the pinned 6+2 settings from the previous lab. The full profile negotiated recovery tickets. The other two did not.

| CSV arm | Transport | Recovery | Notes |
| --- | --- | --- | --- |
| full | WSS | On | TLS 1.3 AES-256-GCM, ordinary pinned prototype with stream replay support |
| tls | WSS | Off | Same TLS suite and exporter authentication without carrier replay |
| ws | WS | Off | Plain WebSocket with a separate throwaway token and fixed laboratory pairing |

Both endpoints used the existing plain WebSocket framing API for WS. Stripe pairing, stream reset and heartbeat were agreed in advance by the two lab peers for this profile. Plain WS does not negotiate all of the secure upgrade features. The TLS configuration loader was retained for the lab executable. The WS network path did not use a TLS handshake. Sender TCP snapshots verified BBR on the eight carriers. The server mappings and pacing logs identify six distinct bulk ports and two isolated interactive ports.

To assess the incremental cost of TLS, compare tls and ws. Comparing full and ws also changes the replay implementation. The two WSS profiles indicate how much replay and its associated buffering may cost. The tests did not force a carrier reconnect. The difference cannot be attributed entirely to cryptography. Record buffering, WebSocket upgrade capabilities and WAN variability also differ.

Each test started fresh peers. Four tagged downloads and four interactive users ran after four seconds of warm-up. Two no-injection rounds lasted 25 seconds each, in reverse order. Random loss trials lasted 15 seconds per arm per loss rate. Kernel drops were scoped to the lab tunnel in both directions. These are probabilities per kernel packet, not measured physical link loss. CPU is summed across the hosts. The tunnel-only CPU column excludes the load drivers and controller. Core-seconds per Gbit divides that figure by receiver Gbps. Memory sums sampled cgroup peaks, which need not occur simultaneously. Each p99 is computed within a trial.

[Per-run results](results/ws.csv) include speed, one-second minima, time above 900 Mbps, both CPU measures, volume-normalized tunnel CPU, interactive p99, memory, retransmissions and transfer errors.

## Findings

All 15 runs completed without recorded transfer errors across 28.95 GB of checked data and 10,756 echo responses. Both peers logged 40 striped data carriers for each profile across its five trials. Each profile was measured for 95 seconds in total.

| Profile | Time-weighted Mbps | Tunnel core-seconds/Gbit | Seconds >900 of 95 | No-injection Mbps | No-injection p99 by run (ms) | Mean peak MiB without injection |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| Full WSS | 792.92 | 1.698 | 23 | 808.78 | 120.37, 244.32 | 97.79 |
| WSS without replay | 812.00 | 1.414 | 35 | 827.04 | 144.62, 135.54 | 60.80 |
| WS without replay | 833.18 | 1.086 | 29 | 850.53 | 235.53, 189.50 | 62.65 |

With replay off in both profiles, WS used 23.2% fewer tunnel core-seconds per Gbit. Throughput was 2.6% higher over the measured workload. WS was slower in the second clean run and at 0.5% and 1% added loss. Echo p99 was higher than WSS without replay in four of five comparisons. Peak memory differences were much larger between the two replay settings than between the two transports with replay disabled.

The first clean trial was favorable to WS. Reversing the order gave 827 Mbps for WS versus 958 Mbps for WSS without replay. Even the faster WSS run fell to 825 Mbps for its slowest second. The evidence supports keeping TLS and profiling replay allocation, copying and buffering before considering production changes. Disabling recovery was a diagnostic control only.
