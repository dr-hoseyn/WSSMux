# WAN path capacity and TCP retransmissions

This diagnostic uses the same two Linux lab hosts as [the pacing experiment](REDISTRIBUTION.md), with no injected drops. Download runs from the remote host to the VPS. Upload goes the other way. These are sequential measurements on a changing path. Do not compare throughput from different time periods as though conditions were identical.

## Method

The standalone [iperf3 results](results/iperf.csv) use iperf3 3.20, a single peer-restricted server, and TCP. Each row reports receiver goodput. The sender's retransmission count is also normalized per decimal GB received. This is not a packet loss estimate. Retransmissions can include spurious retransmissions. The client verified the sender's congestion control in the JSON report.

```sh
# Run only on an isolated test port restricted to the VPS.
iperf3 -s -B "$REMOTE" -p 36487
# On the VPS. Add -R for download and omit it for upload.
iperf3 -c "$REMOTE" -p 36487 -C "$CC" -P "$N" -O 3 -t "$SECONDS_MEASURED" -J
```

* rawgrid tested 1, 2, 4, 6 and 8 parallel connections with BBR and CUBIC, both directions, 12 seconds per row after 3 seconds of warm-up. A small SSH transfer of lab files to the sender overlapped part of this initial sweep. The later download checks ran after setup.
* beforeip and afterip bracketed the application tests with 25-second BBR downloads at 4 and 6 connections in opposite orders.
* replayip repeated the 4, 6 and 8 connection downloads for 15 seconds per case with adjacent CUBIC and BBR trials.

The [matched download trials](results/matched.csv) used the same deterministic, flow-tagged 64 KiB block checks as [the pinned experiment](PINNING.md). Four downloads and four 64-byte interactive echo sessions ran for 25 seconds after a four-second warm-up. The driver ran direct TCP, stock v0.5.0 and fixed pinned 6+2, then reversed the order. The stock sender timed out in run 5 and the receiver reported EOF. We retained that row and repeated the entire reversed triplet in runs 7â€“9. The clean paired comparisons below use runs 1â€“3 and 7â€“9. The direct driver connected to the same backend logic over BBR without WSSMux. Tunnel sessions terminated on loopback. The 6+2 case used the previous balanced controller. No application pacing was added to stock or direct. No streams were restarted inside a measurement window.

Sender TCP counters came from ss -HtOin on the test ports at approximately 0.1 and 24.9 seconds. Deltas cover the eight BBR sockets including the interactive paths, excluding low-volume CUBIC control sockets. Bulk sockets sent more than 1 MB during the sample. The byte percentage uses bytes_retrans divided by bytes_sent, which includes retransmissions. Echo p99 uses the nearest rank within each run. CPU includes the two load drivers and the tunnel processes where applicable. These are end-to-end comparisons with different socket counts. They do not measure TLS cost in isolation.

## Findings

* BBR downloads rose from 156 Mbps on one connection to 997 Mbps on six and 1286 Mbps on eight in the first sweep. BBR uploads reached 1710 Mbps on eight. At six connections the download sender reported 5987 retransmissions per GB received versus 63 for upload.
* In the adjacent download retest, BBR reached 605, 961 and 1285 Mbps with 4, 6 and 8 connections. CUBIC delivered 31, 33 and 84 Mbps. All eight measured data sockets on each tunnel used BBR. The CUBIC result therefore does not explain the gap between WSSMux and the BBR reference.
* Raw four-connection BBR downloads reached 682 and 625 Mbps immediately before and after the first two triplets. Six connections reached 1009 and 914 Mbps. The slowest receiver intervals in both six-socket runs fell below 800 Mbps. The path alone did not sustain the 900 Mbps target in every second.
* In the two clean triplets, fixed 6+2 delivered 853 and 728 Mbps versus 689 and 583 Mbps on stock. Echo p99 rose from 114.51 to 203.82 ms and from 115.78 to 197.81 ms. Four direct bulk flows reached 613 and 571 Mbps. A third direct run reached 502 Mbps, illustrating substantial variation.
* The two paired users in the first 6+2 trial received 237 and 248 Mbps. The two unpaired users received 164 and 204 Mbps. Per-flow variability, the unequal number of TCP sockets, ordered reassembly and pacing all need to be considered. The evidence supports a direction-dependent path constraint and additional performance costs under mixed load. It cannot identify a specific network device or attribute the full difference to TLS.
