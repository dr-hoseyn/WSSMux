# Long RTT and lossy links

Set `version = "2"` on **both** WSSMux endpoints to try early response credit.
Replace existing keys. Leave TLS verification, tokens, routes and timeouts in place.
Check each file with `wssmux check --config FILE` and coordinate the rollout.
A v1-only peer cannot negotiate a pinned v2 session. Restore the previous version
settings on both ends to roll back. Automatic negotiation prefers v1.

For concurrent users try `pool = 4` on the client and `sessions = 4` on both
ends. The extra TCP/TLS connections cost sockets, memory and heartbeats.
Independent carriers allow other users to make progress while TCP repairs
a loss on one carrier. A single stream stays on its original carrier.
Keep the smaller floor if traffic is mostly sequential.

## What changes

A secure v2 opener using the negotiated data heartbeat can send a 16-byte
UPDATE immediately after SYN, before the target. For a fast backend this can
remove one credit round trip from a response larger than 256 KiB. It neither
acknowledges unread bytes nor changes the protocol's implicit starting window.
The grant is limited to 2 MiB and the ordinary receive ceiling. The opener
checks the live stream count when the writer takes SYN. It skips early
credit if another stream has registered or less than half the receive budget
is free. This preserves the ordinary 256 KiB starting window for shared
opens. An UPDATE already sent while alone remains valid if a second user
arrives later. No stream waits for other users to arrive. The shared receive bucket still gates actual buffering. The first
read-based update can grow the window normally. More data may arrive before
a slow consumer reads it. TCP congestion control, retransmissions and backend
delays can dominate the result.

## Reproduce

Build the two releases separately with the pinned Rust toolchain using
`cargo build --release --locked -p wssmux` in independent checkouts, or run
the WAN builds workflow on the candidate with the full baseline ancestor SHA.
Mark downloaded binaries executable. Use a disposable Linux host with Python 3,
OpenSSL, ethtool, util-linux and iproute2 with netem seed support. In a
writable checkout as an unprivileged user run

```sh
sh fixtures/generate.sh
for bin in /path/to/before /path/to/after; do
  for loss in 0 0.1 1; do
    sudo bash tests/wan.sh "$bin" "$loss" 1 1 42
  done
  for loss in 1 3 5; do
    for pool in 1 4; do
      for seed in 43 44 45; do
        sudo bash tests/wan.sh "$bin" "$loss" "$pool" 4 "$seed"
      done
    done
  done
done
```

Arguments are executable, loss percent, carrier floor and cap, simultaneous
users, and seed. Run sequentially or use a separate checkout per process
because the fixture files are shared. The script creates a temporary network
namespace and runs both endpoints as the invoking user. Only hub traffic
gets 80 ms delay per direction and random loss. The harness warms up with
one 2 MiB download per requested carrier in parallel, then measures seven
rounds of 512 KiB responses. Each sample covers local connect through verified
payload receipt. EOF is checked separately. Compare the printed netem drop
counts too. Loss settings are targets and a fixed seed does not guarantee
the same TCP timing or drops across runs.

## Original single-user measurements before the contention fix

[Release build comparison](https://github.com/dr-hoseyn/WSSMux/actions/runs/50660152700)
of d4731c8 and 99b7e1d on one Linux x86-64 VPS with independent network
namespaces, 160 ms simulated RTT, CUBIC and smux v2 on both ends. Each cell
pools three runs of seven responses with one carrier, seed 42. The baseline
series began first. Runs for different conditions overlapped on a shared
host. [Raw timings and qdisc counters](../results/wan-single.txt) include
warm-up and control traffic in the drop counts only.

| Target loss per direction | Median before (ms) | Median after (ms) | Total drops before / after |
|---|---:|---:|---:|
| 0% | 330.6 | 174.1 | 0 / 0 |
| 0.1% | 332.7 | 174.3 | 6 / 6 |
| 1% | 694.4 | 535.8 | 70 / 61 |

The light-loss results are consistent with saving one credit round trip.
At 1% the individual run medians ranged from 332 to 2091 ms before and
176 to 1769 ms after. The first run regressed. Actual drop counts differed,
so the change at 1% cannot be attributed to early credit alone. These
measurements do not predict sustained throughput or an international route.
