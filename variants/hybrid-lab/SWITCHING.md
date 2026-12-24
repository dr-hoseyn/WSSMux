# Live 7+1 and 6+2 WAN experiment

This is a download-only extension of the isolated v0.5.0 lab. The additional automatic mode uses the existing weighted stripe schedule, four ordered bulk connections and four echo users. The experiment changes the work assigned to the seventh carrier while a download is in progress. It does not migrate open arbitrary TCP streams.

## State machine

* **Seven** starts with three striped pairs and one single bulk path. The eighth carrier serves the four interactive users. At least three active downloads and a known spare port are required. Two hot samples trigger a drain. A hot sample means peak feedback above 125 ms, above 110 ms with pressure at least one, or pressure of at least three. Delay over 155 ms or pressure of at least four triggers immediately. Pressure uses the per-socket unsent queue and RTT inflation score in [WAN.md](WAN.md).
* **Drain** sets the weighted scheduler's level to four. At the next ordered run boundary the third pair signals the receiver to skip the companion, leaving two pairs and two single paths. Two successive 500 ms observations must see zero unsent bytes and less than 4096 queued bytes on the spare before the interactive handoff.
* **Six** sends an acknowledgment bit in the first user's echo response. Users 1 and 3 (zero-based) send subsequent requests on their preconnected alternate sockets. Their original connections remain open. No echo is duplicated. The receiver reports which users are on the spare in the next feedback request. In capped mode, per-carrier limits from [LANES.md](LANES.md) apply to busy bulk sockets during this phase only. The spare is excluded.
* **Release** starts after at least four seconds in Six and four consecutive samples with both alternate users confirmed, feedback below 113 ms, pressure below one and at least three active downloads. The driver switches each user back after its outstanding response. The sender waits for fresh feedback with both bits clear before resuming the companion.

The active-user rate budget remains enabled throughout. The added lab signaling travels in the echo payload and the existing weighted per-run marker. The sender samples the previous completed RTT of one interactive user. The reported p99 covers all four. Feedback and kernel queues are observations rather than delivery barriers. A stalled controller or loss of the lab feedback channel can leave the inferred role out of sync. The experiment does not address failover or persistent peer negotiation.

## Results and limitations

The 60-second comparison with no injected loss produced the following [trial data](results/auto.csv). The automatic controller served 581 completed requests via the second interactive carrier and returned to seven bulk carriers six times. The user sessions remained open. The longest drain phase lasted nine samples. The average met the target, but five seconds fell below 900 Mbps.

| Mode | Mean Mbps | Min 1s | Min rolling 5s | Seconds >900 | Cores incl. load | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Stock | 824.88 | 570.95 | 717.33 | 24 | 1.68 | 114.01 |
| Fixed 7+1 | 974.91 | 687.34 | 829.42 | 45 | 2.05 | 130.53 |
| Fixed 6+2 | 1107.11 | 846.20 | 980.84 | 59 | 2.35 | 114.67 |
| Automatic with caps | 1090.45 | 687.34 | 860.04 | 55 | 2.23 | 121.40 |

Two 20-second matrices compared four modes at each loss probability in reverse orders. The first automatic profile used only application pacing. The second enabled independent caps during Six. Neither cleared all gates. One fixed 7+1 run without injected loss in the second matrix recorded a sender timeout and a receiver EOF. The CSV retains the failure. No comparison should treat that run as a clean baseline for 7+1.

The final 25-second matrix adds a feedback experiment. WAN_ALL_ECHO=1 includes RTT observations from all four echo users. When at least four responses are available, the second highest delay controls switching and pacing. The worst observation is retained for diagnosis. Two hot samples above 121 ms, or above 111 ms with pressure at least one, or a single filtered sample above 155 ms trigger draining. Pressure alone cannot trigger this profile. Six requires at least three seconds and three calm samples before release. In the first two matrices and 60-second trial, the automatic backend socket timeout was 180 seconds including bulk sockets. In the final matrix bulk sockets use the same four-second timeout as the other profiles. The alternate echo connections still allow 180 seconds of inactivity. The final matrix repeats stock and fixed 7+1 at each loss level.

**Release blocker.** At 1% injected loss the all-echo run had a sequence or payload mismatch and three connection resets. The controller stayed in Seven throughout the trace. The cause remains unresolved. Fixed 7+1 also had a timeout and EOF in this matrix. A separate 1% retry recorded no transport errors but assigned the first and fourth downloads to the same primary, leaving only six distinct bulk carriers at admission. Its 600.41 Mbps and +109.98% p99 are diagnostic only. Both automatic failures remain in the CSV. After testing, the driver gained a preflight check for seven distinct bulk carriers. The check was tested offline against the captured mappings and in unit tests. It does not fix the integrity error.

Of 14 automatic trials, 12 passed the mapping and transition audit with 28 entries into Six. None met every performance gate. The three clean all-echo runs at 0%, 0.1% and 0.5% averaged 1038.15, 1124.91 and 1039.58 Mbps with p99 changes of +76.72%, +16.50% and −46.02% respectively. Only the middle run cleared 900 Mbps every second. The short sequential trials and large differences in stock p99 limit conclusions about relative latency. Fixed 6+2 was the strongest 60-second result. A production design needs explicit pair identity and acknowledged admission before using the companion.

## Reproduction

Follow [WAN.md](WAN.md) and [LANES.md](LANES.md). Copy switching.py and verify_switch.py with the other Python files. The fifth unit uses TCP 35447 and loopback port 38115. Start both sets of units with wan_units.py. Use a future common T and a fresh pair of output files per command. SIDE is 0 for server and 1 for client. Each case takes the requested duration plus four seconds of warm-up and a two-second gap. Automatic cases add six seconds for service restart before warm-up. Keep the 2000-second unit lifetime in mind.

```sh
export WAN_CHECK=1 WAN_BALANCED=1
python3 wan.py "$ROLE" "$T" 20 0040 2040 3040 4040 4041 3041 2041 0041 2045 4045 0045 3045 304x 004x 404x 204x > "switch$SIDE.jsonl"
export WAN_AUTO_CAPS=1
python3 wan.py "$ROLE" "$T" 20 204x 404x 004x 304x 3045 0045 4045 2045 0041 2041 3041 4041 4040 3040 2040 0040 > "caps$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 60 2040 0040 4040 3040 > "soakauto$SIDE.jsonl"
export WAN_ALL_ECHO=1
python3 wan.py "$ROLE" "$T" 25 2040 0040 4040 4041 0041 2041 0045 2045 4045 204x 404x 004x > "fullfeedback$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 25 404x 004x 204x > "recheck$SIDE.jsonl"
python3 wan_summary.py switch caps soakauto fullfeedback recheck > auto.csv
# Use server mappings for the measured runs only, in trial order.
python3 verify_switch.py --report-invalid automaps.txt switch caps soakauto fullfeedback recheck
# Omit --report-invalid for strict rejection of any failed automatic case.
```

Prefix 0 is stock, 2 is fixed 7+1 Adaptive, 3 is fixed 6+2 Balanced, 4 is automatic. Values for injected loss are 0, 0.1, 0.5 and 1 percent in both directions. The controller never reads the loss setting. WAN_CHECK verifies a sequence number and reproducible payload in every complete 64 KiB bulk frame. It does not check unsent or incomplete data at test cutoff. The one-second throughput gate, CPU including load processes and nearest-rank p99 are as in WAN.md. Six samples count control decisions at half-second intervals, excluding the last sample at cutoff. Alternate echoes count completed requests actually routed to the second interactive carrier.

The weighted prototype numbers pairs by admission order. Only the automatic service restarts between cases to reset this counter. The other services retain TCP state across cases. No service is restarted within a measured window. The server checks its lab mapping for the third companion before routing requests. The driver requires four ordered bulk connections for this experiment. Compare the server mappings with the command trace and the actual alternate-response counts via verify_switch.py. The setup relies on serialized admission, a stable generation and preconnected alternate echo sockets. No public deployment or production default is implied.
