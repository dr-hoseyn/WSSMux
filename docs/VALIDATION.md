# Historical release assessment · Linux x86-64

For the later relay changes see [performance report](PERFORMANCE.md).

**Staging candidate. Production replacement is not recommended yet.** The binary from [release lab 50599978865](https://github.com/dr-hoseyn/WSSMux/actions/runs/50599978865) was built at 2205895. These measurements predate the relay optimization. No production service was replaced.

## Checks

* [Linux CI](https://github.com/dr-hoseyn/WSSMux/actions/runs/50600073186) passed formatting, compilation, 120 Rust tests, example validation, systemd-analyze verify, debug failover and Clippy with warnings denied. Optional application features were also linted for Linux. The systemd unit was checked statically, not installed on a managed host.
* Release lab verified both mixed directions with the pinned stock Rust service and byte-checked random echoes with EOF. It exercised an unavailable primary at startup, a dead intermediate backup, IPv4 to IPv6 and back, data-only interruption with surviving control, overlapping outages, reconnection, slow primary, health preference changes while an established stream continued, negative TLS/identity/token checks and accepted/rejected reloads. Synthetic unit sequences cover hysteresis, jitter, intermittent candidates, lost probes and recovery. No assertion of seamless session migration.
* [RustSec scan](cargo-audit.json) using cargo-audit 0.23.0 reported zero known vulnerabilities and zero warnings for 66 dependencies. See [review](SECURITY.md).
* Early CI attempts failed on a CRLF shell script, missing negative certificate fixtures and OpenSSL's rejection of a negative validity interval. These were fixed by LF normalization and explicit test certificate dates. The local Windows GCC shim could not compile ring. Linux CI built and ran the deliverable. No Windows support claim.

## Controlled recovery

[Selected release logs](../results/failover.txt). One observation per condition. A separate Linux network namespace added 5 ms delay, 2 ms variation and 1% random loss to all loopback packets, including the echo path. Recovery includes re-establishing working application traffic. Control numbers include polling a one-second status snapshot and are upper observations, not precise detection times. The simultaneous test includes one second before restoring the primary.

|Event|Loopback seconds|Impaired seconds|
|---|---:|---:|
|Data only|0.082|1.119|
|Control v4 to v6|0.485|2.633|
|Both paths down then v4 restored|3.013|2.919|

A [separate debug run](https://github.com/dr-hoseyn/WSSMux/actions/runs/50600393639) silently discarded bytes while keeping TCP open. The first backup connection was observed after 12.203 s and a verified echo after 12.215 s. The clock starts when the relay stops forwarding, so detection and reconnect delay are included.

Health trial client CPU was 0.01 s over 3.80 s locally and 0.03 s over 13.54 s impaired. These short intervals include echo and background tasks, so they cannot isolate probe cost.

## Paired Rust measurements

[Full CSV](../results/standalone.csv) includes [first extraction](https://github.com/dr-hoseyn/WSSMux/actions/runs/50599587133), [intermediate](https://github.com/dr-hoseyn/WSSMux/actions/runs/50599832298) and [release lab](https://github.com/dr-hoseyn/WSSMux/actions/runs/50599978865). Each runner measured the stock 76fa9611 standalone Rust pair first, then the new pair. Both ran the same mapping, 16 sessions, two workers per endpoint, per-carrier target 1024, 16384 user limit and identical PKI. The new pair also used snapshots, a leaf pin and managed heartbeat negotiation. Health steering was disabled during throughput tests. These are service comparisons, not isolated measurements of a single change.

Release lab values below. Each cell gives stock / extracted. Mbps counts one direction of verified 16 KiB round trips. CPU seconds and RSS MiB combine the two tunnel processes only, sampled across or at the end of the traffic interval. RSS is not peak memory. Setup used batches of up to 1024 connections. The Python load generator shares the runner and can limit results.

|Streams|Mbps|p95 ms|p99 ms|CPU s|RSS MiB|
|---:|---:|---:|---:|---:|---:|
|1|792 / 787|0.192 / 0.202|0.217 / 0.216|0.45 / 0.47|11.79 / 13.03|
|100|2390 / 2809|6.27 / 5.26|11.31 / 11.83|0.48 / 0.43|30.64 / 32.23|
|1024|1546 / 1739|136.93 / 125.93|144.06 / 133.47|0.73 / 0.70|128.91 / 135.25|
|10000|1100 / 1063|1738 / 1928|2068 / 2285|13.94 / 14.29|487.27 / 528.47|

At 10,000 streams, throughput fell 3.3%, RSS rose 8.5% and p99 rose 10.5% in the release sample. The earlier intermediate run recorded 1450 / 1467 Mbps and 471 / 483 MiB. Variation and fixed test order preclude a general performance claim. Keep the existing scheduler until repeated, randomized measurements isolate a bottleneck. Six OS threads and 20036 / 20042 file descriptors were observed at 10,000 streams. Thread count does not measure Tokio tasks.

Both pairs handled 500 additional short connections. The extracted pair then kept one quiet connection usable during 120 one-second cycles with separate 64 KiB transfers, with zero observed control reconnects. Client RSS was still about 250 MiB at the final snapshot. This warrants a longer memory-retention study. An instrumented GNU build recorded 36532 combined allocation calls during 1000 additional 16 KiB transfers plus sampling. There is no matched allocation baseline.

## Reproduction and remaining gates

Run the manual Lab workflow for an isolated comparison. Set soak for a longer mixed idle case. The tests use temporary certificates, ephemeral processes and loopback ports. Earlier runs used ports 33180 through 33185. The current lab checks a free block below the usual ephemeral port range before startup. The loss script requires a disposable Linux environment supporting unshare and tc. The default CI needs no BackPack checkout.

Outstanding work before migration includes multi-hour and multi-day soak, sustained bulk traffic, real WAN and deployed-peer trials, repeated randomized paired benchmarks, matched allocation and Tokio task counts, syscall and context-switch profiling, memory pressure after repeated peaks, and operational rollback drills. No public endpoint, customer VPS or production credential was used. Historical benchmark data remain separate from this report.
