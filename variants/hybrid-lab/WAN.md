# WAN download controller

This experiment changes only the external lab controller. The previously built v0.5.0 stock and patched binaries ran unchanged on both hosts. Each endpoint used two Tokio workers. Seven bulk carriers provide three pairs and one single path. Four echo users share the eighth carrier. The client paces downloads only. Upload behavior is unchanged.

See [independent socket pacing and 6+2 isolation](LANES.md) for a separate follow-up using the fourth unit.

## Observations

In the 60-second four-download trial with no injected loss the active controller cleared all three gates. Its 1163.74 Mbps mean was 31.2% above stock and 7.5% above prior Hybrid. The two 15-second trials on that same profile had p99 increases of 65.81% and -2.98% relative to their own stock references. A single longer pass is insufficient evidence of repeatability.

| Mode | Mean Mbps | Min 1s | Min rolling 5s | Seconds >900 | Cores incl. load | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Stock | 886.94 | 656.45 | 822.48 | 36/60 | 1.65 | 108.65 |
| Prior Hybrid | 1082.94 | 760.71 | 946.90 | 57/60 | 2.02 | 130.20 |
| Adaptive | 1163.74 | 988.08 | 1107.43 | 60/60 | 2.09 | 111.62 |

Single-user goodput rose from 314.94 Mbps on prior Hybrid to 553.77 Mbps, still below 900. On the separate 35-second join/leave trial the measured ten, fifteen and ten second phases averaged 552.14, 1169.08 and 548.16 Mbps. The first four-user sample at 10.5 seconds reduced the individual rate from 580 to 300 Mbps. The count returned to one at second 25. The final sample at shutdown does not affect delivered data and is omitted from rate diagnostics.

See [per-trial measurements](results/wan.csv). In the initial 15-second trials Adaptive missed the p99 gate at 0.1% added loss. At 0.5% its slowest second was 868.63 Mbps. At 1% it passed all gates, although p99 remained high at 229.99 ms against a stock reference of 408.14 ms. Four interactive users share one TCP carrier, so a retransmission there may stall several echoes. The experiment cannot establish the cause of an individual spike.

## Algorithm

Every 500 ms the client samples Linux TCP_INFO with ss. An established backend socket becomes active after at least 64 KiB of newly acknowledged data in a sample. Closed sockets leave immediately. Open sockets stay in the divisor for up to 1.5 seconds after their last qualifying sample so a short stall does not give the other users a sudden boost. Slow transfers below the threshold can be missed. This heuristic requires the dedicated backend port.

For each busy carrier the pressure score is the greater of unsent bytes divided by 512 KiB and RTT inflation over minimum RTT divided by 20 ms. Send-Q includes unacknowledged payload in flight, so using the entire queue as backlog would overreact on a 95 ms path. Pressure comes from each socket individually. One shared rate file still applies the same per-user limit to all downloads. A congested carrier can therefore slow unrelated streams.

* Adaptive starts at 1150 Mbps and varies the aggregate target between 1040 and 1200. Persistent pressure or simultaneous high echo delay and a hot carrier reduce the target. A single user can receive up to 580 Mbps.
* Guard starts at 1080 Mbps and ranges from 1000 to 1120. One hot carrier or an echo above 125 ms immediately reduces the budget by 50 Mbps and holds increases for four samples. With a single user, the limit falls from 580 to 500 Mbps during this hold.
* The sender resets pacing after one second without fresh feedback. Pacing begins after the first sample in the measured interval. The first four seconds are warm-up. Echo feedback uses the preceding completed round trip from one of four echo connections. Late responses can arrive after pressure has subsided.

## Reproduction on disposable Linux hosts

Use two synchronized Linux hosts with Python 3.10+, cgroup v2, systemd with IP filtering, ss and nftables. The client needs permission to apply temporary rules to the test ports. The service names, backend port and scratch file names are dedicated to this experiment. Keep them free and run one driver per host. Use private 0700 working directories without spaces. Build stock and tuned from the same v0.5.0 archive as described in the main lab README, with the lab patch applied only to tuned. Copy these binaries and the Python lab files into each working directory.

Provide a shared random token in secret with mode 0600, a short-lived lab.pem with DNS SAN lab.test and CA false on both hosts, and the matching lab.key on the server only with mode 0600. Export LAB_SERVER and LAB_CLIENT on both hosts as the respective test IPv4 addresses. Run `python3 wan_units.py server` on A and `python3 wan_units.py client` on B. Verify nine established connections on each of TCP ports 35443 through 35447 before starting. The server exposes test user ports 38111 through 38113 only on loopback. The client's local backend uses 39111.

Set ROLE to server on A and client on B. Set SIDE to 0 on A and 1 on B. For each command choose a new common future Unix timestamp T on both machines. Wait for the preceding pair to exit. Keep the units running between trials.

```sh
python3 wan.py "$ROLE" "$T" 15 2010 1010 0010 0040 1040 2040 1041 2041 0041 2045 0045 1045 004x 104x 204x 2040 1040 0040 > "active$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 35 2040v > "shift$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 60 0040 2040 1040 > "steady$SIDE.jsonl"
WAN_GUARD=1 python3 wan.py "$ROLE" "$T" 15 0040 2040 0041 2041 2045 0045 204x 004x 0010 2010 > "guard$SIDE.jsonl"
```

Case digits give the mode (0 stock, 1 prior Hybrid, 2 adaptive), direction (0 download), number of bulk users, and added loss in thousandths (x means ten). Mode 3 uses the additional lanes experiment. Mode 4 is the [automatic role switch](SWITCHING.md) and needs switching.py. The v suffix schedules one user, three additional users after ten measured seconds and their departure at second 25. Each run also has four closed-loop 64-byte echo connections. A two-second gap separates cases. The temporary client nftables table matches both directions of only the peer and active hub port. After interruption verify no wan_lab_ table for the driver PID remains. Stop the transient services with `python3 wan_units.py "$ROLE" stop` on each host. Combine both sets of logs and run `python3 wan_summary.py active shift steady guard > wan.csv`.

## Measurement limits

The WAN path was uncapped. No offload, host route or kernel tuning changes were made. Random drops act on kernel packets that can contain multiple TCP segments. The probabilities describe injected loss, not measured physical loss. Time-separated trials share neither identical drop sequences nor identical cross traffic. Long-lived connections carry congestion state between runs. Repeated random 64 KiB payloads exercised real TLS forwarding. The driver counts delivered bytes without hashing the entire stream.

The strict gate requires every non-overlapping measured second above 900 Mbps, average combined CPU below four cores including the driver, and nearest-rank echo p99 no higher than 110% of the paired stock value. CPU includes both endpoint cgroups, the load processes, controller and their child processes. It excludes unrelated host work and some kernel network processing. The CSV also records endpoint-only CPU and the minimum rolling five-second rate. Each p99 pools completed echo requests started inside the measured interval. End-of-test disconnects may be omitted. The variable trial has no paired reference. A short passing trial does not establish production stability.


## Guard follow-up

The short guard trials used fresh stock references. Guard reached 1009, 1040, 968 and 949 Mbps at 0, 0.1, 0.5 and 1% added loss. None cleared every gate. At 0.1% all 15 seconds exceeded 900 Mbps but echo p99 was 14.82% higher than stock. At 1% two seconds fell below 900. Keep both modes experimental. The profile thresholds are calibrated for this path.
