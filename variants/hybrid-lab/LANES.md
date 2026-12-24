# Independent carrier pacing on the WAN lab

This follow-up compares the stock v0.5.0 binary, previous fixed-share Hybrid, active-count Hybrid and a 6+2 experiment. [WAN.md](WAN.md) describes the two-host setup, measurement and limitations. All profiles use the same release builds as that experiment. The application and protocol remain unchanged.

## Findings

In the second 60-second comparison Balanced delivered 1074.59 Mbps versus 1004.40 Mbps for Adaptive. Echo p99 was 115.24 versus 187.76 ms. Balanced cleared 900 Mbps for 55 of 60 seconds and Adaptive for 50. Neither met the full stability gate. In the first comparison independent pacing delivered 1065.54 Mbps versus 1130.72 for Adaptive, clearing the threshold for 56 versus 58 seconds.

In the 15-second matrices the independent profile cleared all gates only at 0.5% added loss. Balanced cleared them only without added loss. At 1% Balanced reached 972.92 Mbps against 1106.52 on Adaptive with similar p99. Its slowest second was 568.44 Mbps. At 0.5% the two rates were 1039.64 and 1058.01 Mbps, with p99 of 114.40 and 189.63 ms respectively. In single-user runs Balanced reached 524.32 Mbps against 533.47 on Adaptive.

Independent pacing favored striped users. In the short four-user run without injected loss the slowest and fastest users received 184 and 368 Mbps. Balanced narrowed that range to 232–287 Mbps in its own run. The separate active-count reference in the latter run reached 273–303 Mbps. With one, four and then one active downloads, independent mode averaged 446, 1034 and 405 Mbps by phase.

Keep both profiles experimental. Neither consistently dominates the previous controller. [Per-trial data](results/lanes.csv) shows all comparisons.

## Reservation and rate control

The new driver opens four interactive connections first, alternating two lab loopback source addresses. The existing lab scheduler routes these to distinct carriers, two echoes each. With both occupied, the scheduler cannot borrow the seventh carrier for a third bulk pair. Four downloads use two striped pairs and two single paths. This relies on test admission order and the echo users staying connected. It is not a permanent reservation for arbitrary production traffic.

On the sending host the controller samples active carriers every 500 ms. Each has a separate Linux SO_MAX_PACING_RATE cap. The driver reads back every set value. Inactive paths revert to their original caps. The test only targets established IPv4 TCP sockets matching the dedicated experimental client service and server hub. The kernel can send more slowly than a cap. Application goodput excludes framing and retransmissions.

* In independent mode, at most two busy carriers start at 360 Mbps each. With more carriers, the initial limit is 1420 Mbps divided by the number of busy carriers, bounded to 205–340 Mbps. A six-carrier load gives 237 Mbps each. High pressure cuts only that carrier by 14 or 28 Mbps per sample down to an 80% floor. Low pressure restores 8 Mbps per sample. No additional application rate limit is active.
* Balanced mode combines the active-user application limit with per-socket limits. Each single-path user needs room for its whole budget. With multiple users, the socket cap starts 30 Mbps above the per-user budget, with a minimum starting cap of 322 Mbps. The floor is 88% of the starting cap. One active user starts at 360 Mbps per socket. Both modes use the same queue and RTT inflation score as Adaptive.

## Running the follow-up

Use dedicated Linux x86-64 hosts. Follow [WAN setup](WAN.md), including the peer IP environment variables and credentials. This launcher adds the lanes unit on hub 35446 and loopback port 38114. Copy lane.py with the other scripts. Only mode 3 requires permission for pidfd_getfd on the isolated tuned process. Use a disposable lab where this is already allowed. The driver verifies its executable and working directory and closes duplicate descriptors within each sample. Stop the transient units if a driver is forcibly terminated. Socket caps can outlive a killed driver until the sockets close.

Choose a new common future T for each pair of commands, running one side on each host. Case prefix 3 selects 6+2. The balanced profile uses the same service with WAN_BALANCED=1. The first and second matrices run in opposite order. The two comparison groups have separate stock references.

```sh
python3 wan.py "$ROLE" "$T" 15 3040 2040 1040 0040 0010 1010 2010 3010 2041 3041 0041 1041 1045 0045 3045 2045 004x 104x 204x 304x > "lanetest$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 60 0040 3040 2040 1040 > "longlane$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 35 3040v > "joinlane$SIDE.jsonl"
WAN_BALANCED=1 python3 wan.py "$ROLE" "$T" 15 304x 204x 104x 004x 2045 3045 0045 1045 1041 0041 3041 2041 3010 2010 1010 0010 0040 1040 2040 3040 > "balanced$SIDE.jsonl"
WAN_BALANCED=1 python3 wan.py "$ROLE" "$T" 60 3040 2040 0040 > "sustain$SIDE.jsonl"
python3 wan_summary.py lanetest longlane joinlane balanced sustain > lanes.csv
# Use the server lanes.log from exactly these trials, starting empty.
python3 verify_lanes.py lanes.log lanetest1.jsonl longlane1.jsonl joinlane1.jsonl balanced1.jsonl sustain1.jsonl
```

The summary includes two additional types of metrics. Lane caps reflect the configured socket ceilings, while min_rate and max_rate describe the application limits. Zero indicates unrestricted application writes. Per-user rates divide each user's delivered bytes by the whole test duration. Only compare concurrent users with equal lifetimes. Peak cgroup memory sums the two maxima of memory.current at 500 ms intervals, including socket accounting. The CPU gate includes the harness. Only the download direction is evaluated.

The one-second gate is strict. A five-second rolling minimum above 900 Mbps can coexist with a failing one-second bin. Independent network runs experience different congestion and loss sequences. The test is an engineering screen, not proof of long-term reliability.
