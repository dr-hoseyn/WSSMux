# Pinned carrier and integrity experiment

This opt-in experiment follows [the earlier integrity failure](SWITCHING.md). It is restricted to four constant downloads and four interactive users. Both peers must run the same patched binary and flags. No production transport, protocol or defaults are changed.

## Failure analysis

In the earlier 1% retry the first and fourth downloads shared a primary. The old scheduler ranks deprioritization ahead of occupancy. An occupied healthy entry could outrank an idle deprioritized one. This explains how reuse was possible. We did not record the selection keys at the instant it happened.

A separate failed transfer had a sequence or payload mismatch while still in Seven. The two processes used independent ordinal counters to decide which pair expected a scheduling byte. A different admission order can put a control byte into a data stream or consume a data byte as a command. This is a plausible mechanism. The earlier capture does not establish the root cause.

## Changes

* WAN_PIN=1 enables LAB_PIN for modes 3 and 4. The driver binds each download to its own loopback address, 127.0.0.11 through .14. The server maps those addresses to entry indices 0 through 3 in the eight-carrier pool. Occupied, recovering or wrong-epoch entries are rejected. Companion indices 4 and 5 belong to users 0 and 1. Only the automatic layout gives index 6 to user 2. LAB_SIX makes this independent of echo admission timing. If a required companion cannot open, the lab rejects the stream.
* Each duplex pair sends a one-byte role (1 through 3) on the reverse companion before starting its stripe cursors. The download sender reads this byte before choosing the schedule. The third pair uses the existing weighted schedule marker. Single paths have no role byte. This is private lab framing, without capability negotiation, failover or a reconnection handshake.
* The server records LABPIN by flow ID. The driver sorts these records, requires distinct ports and finds the spare by identity. Every complete 64 KiB download block has a big-endian sequence number, a flow tag and deterministic payload. The comparison covers complete blocks including warm-up. It cannot certify bytes still in flight at cutoff. No upload or arbitrary live-stream migration was measured.

## Measured results

[Per-trial CSV](results/pin.csv) includes CPU in cores summed across both machines with load drivers, nearest-rank p99 and seconds above 900 Mbps. The 20-second matrix used one feedback user for switch decisions. Echo p99 includes all four users.

| Added loss | Stock Mbps | Fixed 6+2 Mbps | Automatic Mbps | Fixed p99 ms | Auto p99 ms | Stock p99 ms | Fixed seconds >900 | Auto seconds >900 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 858.89 | 1101.50 | 1089.52 | 108.62 | 107.94 | 111.16 | 19 | 20 |
| 0.1% | 834.09 | 1085.38 | 1026.27 | 110.70 | 245.24 | 112.28 | 18 | 16 |
| 0.5% | 826.23 | 1012.66 | 797.57 | 230.83 | 244.76 | 405.96 | 17 | 7 |
| 1% | 769.81 | 956.80 | 890.06 | 231.41 | 230.47 | 407.28 | 16 | 11 |

Fixed 6+2 exceeded 900 Mbps for 70 of 80 seconds versus 54 for automatic. Fixed 6+2 also kept every five-second rolling average above 900 Mbps in this matrix. At 0.1% automatic p99 rose 118.42% versus stock. Feedback spikes occurred even in Six with just 232 queued bytes on the spare. The queue sample does not localize latency to that socket.

The initial separate 1% trial favored automatic at 944.92 Mbps over fixed at 851.97. In the 25-second reordered trial automatic reached 934.22 Mbps with 225.87 ms p99, 1.93 cores including load and 14 seconds over 900. Fixed reached 853.10 Mbps. Stock reached 703.57 Mbps with 405.87 ms p99. The reversal in rank at 1% makes a universal winner hard to justify.

The 60-second comparison without injected loss favored fixed 6+2. It delivered 1006.93 Mbps at 2.14 cores including drivers, 108.84 ms p99 and 50 seconds above 900. Automatic delivered 925.41 Mbps at 1.97 cores, 225.78 ms p99 and 38 seconds above 900. Stock delivered 799.40 Mbps at 1.64 cores and 111.45 ms p99. Only the short 20-second automatic trial without added loss cleared every gate.

The 21 runs checked 958,796 complete blocks in measured windows (62.84 GB) and recorded 21,161 echo responses. All seven fixed and seven automatic assignments passed the offline audits, including 21 transitions into Six and the reordered case. No sequence, content or transfer error was recorded. This neither establishes the cause of the earlier failure nor demonstrates production safety. Keep fixed 6+2 as the next experimental baseline.

## Reproduction

Use the paired [WAN setup](WAN.md) and [switching procedure](SWITCHING.md). Use a new private lab directory on each host. Copy verify_switch.py as well. Export the flags before starting wan_units.py on both hosts. The binaries for these runs came from the same v0.5.0 archive, compiled with Rust 1.100.1, Zig 0.14.1 as the C toolchain, the release profile and profile-alloc. Stock has no lab patch. Use a fresh shared future epoch T for each command and wait for both drivers to finish between commands.

```sh
export WAN_PIN=1 WAN_CHECK=1 WAN_AUTO_CAPS=1 WAN_BALANCED=1
python3 wan_units.py "$ROLE"
python3 wan.py "$ROLE" "$T" 20 404x 304x 004x > "pinloss$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 20 0040 3040 4040 4041 0041 3041 3045 4045 0045 004x 304x 404x > "pinned$SIDE.jsonl"
WAN_REORDER=1 WAN_ALL_ECHO=1 python3 wan.py "$ROLE" "$T" 25 404x 004x 304x > "reversepin$SIDE.jsonl"
python3 wan.py "$ROLE" "$T" 60 3040 0040 4040 > "pinlong$SIDE.jsonl"
python3 wan_units.py "$ROLE" stop
# Gather server logs from these cases and JSONL files from both sides.
grep '^LABMAP ' auto.log > automap.txt
grep '^LABMAP ' lanes.log > lanemap.txt
python3 verify_switch.py automap.txt pinloss pinned reversepin pinlong
python3 verify_lanes.py lanemap.txt pinloss1.jsonl pinned1.jsonl reversepin1.jsonl pinlong1.jsonl
python3 wan_summary.py pinloss pinned reversepin pinlong > pin.csv
```

The third trial group starts user 2 first, then 3, 1 and 0, and enables the all-echo feedback profile from the earlier failed run. It is an integrity stress case. It does not isolate the performance effect of connection order. Only automatic services restart between cases, as in the earlier matrix. These are sequential short WAN trials. The 1% setting is the random drop probability on the dedicated tunnel ports in both directions. The stock p99 reference is paired by group and loss setting.
