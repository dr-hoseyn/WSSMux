# Relay optimization · Linux x86-64

## What changed

The earlier lab compared stock standalone Rust against a service that also negotiates the managed heartbeat and carrier warm-up, checks an optional certificate pin, publishes status and listens for Unix signals. It always ran stock first. The original measurements do not separate scheduling variation from those feature costs. The previous [release assessment](VALIDATION.md) remains available.

* Both implementations originally allocated two 2 KiB relay buffers per endpoint and kept promoted buffers while the stream was idle. A successful bulk read could tie up a large grant for the entire stream lifetime. Once the grants ran out, new busy streams needed multiple small reads, admissions and acknowledgement waits. This was especially expensive at high concurrency.
* TCP relay input now waits for socket readiness. The smux reader acquires scratch storage only after data is present. Single-producer writes return the scratch buffer after smux takes ownership, before waiting for the same final acknowledgement. There is no replay on cancellation. Reads keep the existing receive-credit accounting and handle empty reads, FIN and resets separately.
* Each worker can cache one 2 KiB, 32 KiB and 128 KiB buffer. Outstanding regular and bulk leases are capped at 1024 and 8 per endpoint, with 2 KiB fallback when exhausted. A blocked socket can still hold a lease. Only the valid prefix of a reused buffer is sent. The cache keeps plaintext in process memory until reused or dropped.
* The previous Mio listener requested a backlog of 128. The new listener requests 4096, subject to the system cap, without changing system settings or application admission limits. The benchmark opens up to 1024 connections at a time. The old echo target also had a short queue. The repeated comparisons raise the echo target backlog to 4096 for **every** variant. The setup delays are consistent with accept-queue pressure. Packet retransmissions were not independently counted.
* With workers=1, Tokio now runs on the service thread. With two or more workers it retains its multithreaded runtime. This leaves TLS verification, smux framing, socket traffic, control/data keepalives, route checks and status enabled. A single worker is sensitive to blocking file I/O and CPU saturation. Keep the status file on a local filesystem.

## Matched service comparison

[Run 50601145569](https://github.com/dr-hoseyn/WSSMux/actions/runs/50601145569) at 26ddbd0, [raw observations](../results/50601145569.csv). Three passes rotate the starting variant. Stock is standalone BackPack Rust at 76fa9611, before is the previous extraction at 8e9ef8c, after is the optimized relay. All pairs used two workers per endpoint. Reported values are medians, calculated independently for each metric.

|Streams|Pair|Mbps|p50 ms|p95 ms|p99 ms|CPU s|RSS MiB|Setup p95 ms|FDs|Threads|
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|1|stock|1034.02|0.135|0.194|0.217|0.33|12.18|0.333|22|6|
|1|before|872.84|0.139|0.208|0.224|0.36|13.34|0.287|28|6|
|1|after|900.61|0.136|0.205|0.219|0.35|12.96|0.341|28|6|
|100|stock|4173.35|2.986|3.85|7.581|0.3|31.66|9.376|220|6|
|100|before|4127.56|2.984|3.868|7.981|0.31|33.19|9.244|230|6|
|100|after|4412.14|2.925|3.484|3.902|0.3|17.95|9.282|230|6|
|1024|stock|2708.64|39.318|88.345|94.921|0.47|128.61|1069.694|2068|6|
|1024|before|2888.53|37.453|78.265|91.809|0.45|134.77|1072.079|2086|6|
|1024|after|3729.15|33.677|44.695|50.673|0.29|42.27|90.571|2086|6|
|10000|stock|1687.68|678.75|1113.721|1266.881|8.94|479.51|120.674|20036|6|
|10000|before|1667.23|707.948|1137.01|1340.131|8.73|482.54|122.304|20042|6|
|10000|after|2501.87|478.107|595.617|628.517|3.31|218.3|119.471|20042|6|

At 10,000 streams the optimized pair used 54.5% less resident memory and 63.0% less CPU time than stock for the same echo workload. Throughput rose 48.2% and p99 fell 50.4%. At 1024 streams the p95 time to connect and echo one byte dropped from 1069.7 to 90.6 ms. At one stream the optimized pair still trailed stock by 12.9% in throughput on this runner. This prompted the worker comparison below.

## Worker comparison

[Run 50601562893](https://github.com/dr-hoseyn/WSSMux/actions/runs/50601562893) at f7adf13, [raw observations](../results/50601562893.csv). Stock and after use two workers. Stock1 and one use one configured worker on each endpoint. Each variant starts in each position. Eight trials at one stream and four at each higher level. Compare within each runner, since VM speed differs between runs.

|Streams|Pair|Mbps|p50 ms|p95 ms|p99 ms|CPU s|RSS MiB|Setup p95 ms|FDs|Threads|
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|1|stock|1117.775|0.1145|0.1305|0.14|0.32|11.81|0.323|22.0|6.0|
|1|one|1133.735|0.1135|0.1285|0.1365|0.32|11.8|0.31|28.0|2.0|
|1|after|1117.895|0.114|0.13|0.139|0.335|12.56|0.3005|28.0|6.0|
|1|stock1|1130.15|0.114|0.128|0.14|0.32|11.36|0.3355|22.0|4.0|
|100|stock|3496.375|3.5605|4.7325|9.1275|0.325|31.015|11.303|220.0|6.0|
|100|one|4189.53|3.05|3.5945|4.4415|0.235|18.295|10.234|230.0|2.0|
|100|after|4025.965|3.0935|3.9985|4.8065|0.295|18.0|11.045|230.0|6.0|
|100|stock1|3578.915|3.5345|4.306|11.0505|0.27|30.105|11.919|220.0|4.0|
|1024|stock|1968.86|57.7445|108.241|119.501|0.575|128.665|136.8085|2068.0|6.0|
|1024|one|2582.64|49.149|70.9465|82.3615|0.34|44.82|131.9825|2086.0|2.0|
|1024|after|2408.075|53.3605|61.871|66.9795|0.355|39.15|131.493|2086.0|6.0|
|1024|stock1|1922.565|47.4995|141.8895|183.059|0.5|127.04|1074.397|2068.0|4.0|
|10000|stock|1238.805|905.6945|1550.939|1817.4715|12.405|491.82|186.7655|20036.0|6.0|
|10000|one|2163.92|576.3855|761.023|829.5215|3.715|276.26|232.378|20042.0|2.0|
|10000|after|2038.425|630.244|696.26|704.513|4.03|191.025|203.4605|20042.0|6.0|
|10000|stock1|1075.1|801.101|2475.783|3252.435|9.53|495.265|288.8775|20036.0|4.0|

## Choosing workers

Keep the default two workers when tail latency and memory at high concurrency matter. At 10,000 streams versus stock with two workers the second run delivered 64.5% higher throughput, 67.5% less CPU time, 61.2% less RSS and 61.2% lower p99. The p95 time to establish a stream and echo one byte increased 8.9% to 203.5 ms. The two-worker single-stream throughput difference was below 0.1%, while CPU time increased from 0.320 to 0.335 seconds and RSS increased by 0.75 MiB. The initial run had worse single-stream results. The difference is not a robust single-stream speedup.

For a small host, try workers=1 on both endpoints. It achieved 1134 Mbps on one stream and 2164 Mbps at 10,000 in this lab. At that load it used 276 MiB and p99 was 830 ms, compared with 191 MiB and 705 ms for the two-worker service. A single worker still requires an appropriate connection limit, session count, backend capacity and open-file budget. Neither setting minimizes every metric. Leave capacity and security settings independent of this choice.

The optimized service consistently held more descriptors than the standalone reference, including 28 versus 22 for a single stream. The comparison includes operational features absent from the reference. It does not isolate the cost of each descriptor. Idle RSS at one stream remains above stock. The 10,000-stream setup tail and single-stream performance remain opportunities for profiling.

## Method and limitations

Both endpoints and the Python echo/load generator shared a GitHub-hosted Ubuntu runner. Each pair used the same short-lived test PKI, 16 sessions, a 16384 connection limit and 1024 streams per carrier. Health monitoring was disabled for throughput measurements. The client verified 16384-byte echoes for max(4, floor(4096 / streams)) rounds per stream. Mbps counts payload in one direction. CPU seconds combine both processes across the traffic interval only. RSS, descriptors and OS threads are summed at the end of traffic before closing connections. The idle_mib column is a snapshot after the setup byte, not a long idle period. P95 setup includes the first echoed byte.

These results apply to the measured workload. There is no guarantee of improvement for every packet size, percentile, CPU or route. Resource differences include the newer signal and status handling and potentially additional warm carriers. The OS thread count is not a Tokio task count. The comparison tests a combined change and does not attribute percentages to individual lines. Run the Compare workflow for the worker experiment or use the pinned earlier revision for the three-build comparison.

## Independent release check

[CI 50601562767](https://github.com/dr-hoseyn/WSSMux/actions/runs/50601562767) passed 122 Rust tests, including two new ownership tests for lazy destinations, short reads, cancellation, FIN and release before acknowledgement. Formatting, Clippy, service validation and silent failure checks passed. [Lab 50601595551](https://github.com/dr-hoseyn/WSSMux/actions/runs/50601595551) at f7adf13 ran the original lab layout, including the smaller echo backlog and stock-first order. See [measurements](../results/50601595551.txt).

With two workers at 10,000 streams, throughput rose from 1088.70 to 1636.09 Mbps. Process CPU time fell from 14.13 to 5.14 seconds, and RSS fell from 473.34 to 187.98 MiB. Setup for the entire batch took 19.67 seconds versus 18.59. One stream recorded 724.48 versus 745.66 Mbps, a 2.8% regression. Changes to the tunnel cannot remove a queue bottleneck on the backend itself.

The mixed-version echo tests in both directions passed. Data-only fallback and control reconnection passed both directly and under 1% packet loss plus delay. Both pairs completed 500 short-lived transfers. The tuned client recorded no control reconnect during a 120-cycle mixed idle test. The separate allocation build counted 27,707 calls during 1,000 additional transfers, versus 36,532 in the earlier [extracted service lab](VALIDATION.md). Those two allocation counts include sampling overhead and are from different runners. No original Rust allocation comparison was measured.

The Linux binary SHA-256 for the earlier performance run (`f7adf13`) is 63f9f663e5ba9ee6b0514f112c79401c0b10ddc23b0a726f4b3e2b212c7655b9. Treat this as a staging build. Real WAN, sustained bulk traffic, multi-day memory behavior and deployment-specific verification remain open.
