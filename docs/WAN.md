# Long RTT and lossy links

## Carrier congestion control

Set this top-level TOML option on the sending peer. Set it on both peers to select BBR for both directions.

```toml
carrier_congestion = "bbr"
```

- `auto` (default) keeps the existing behavior. On Linux, framed data connections with the negotiated four-second heartbeat prefer BBR when the socket uses CUBIC and the kernel lists BBR as available and allowed. Otherwise the socket keeps its existing policy.
- `system` leaves each socket's inherited algorithm untouched.
- `bbr` and `cubic` require Linux and an algorithm permitted for the service user. Configuration checking and startup test the choice on a temporary socket. An explicit setting that fails on a new data socket fails that upgrade.

The setting is local to the Rust implementation and applies to new and rejoined WSSMux and WSMux data carriers. It leaves control connections, probes, application sockets and system defaults alone. No wire negotiation is required. Run `wssmux check --config <file>` as the service user and restart each changed peer. On Linux use `ss -tin` to inspect the active data sockets.

## Experimental adaptive placement and pacing

On both endpoints, set `adaptive_scheduler = true`. On the server it enables the load-aware scheduler
and adds a bounded TCP queue-drain penalty to its existing placement rank.
The Linux socket sampler considers ACK progress, unsent bytes, RTT inflation
above the socket minimum, and new retransmissions. It uses two consecutive
samples with persistent unsent data. The extra penalty decays when pressure
clears and is reset on carrier replacement. The client sends its adaptive
pressure using the existing authenticated TCP score hints, so the server can
consider the reverse direction as well. It affects new stream placement.
Adaptive placement discounts stale feedback on idle carriers, penalizes sharing
a live bulk queue, and asks for up to two warm spares when eligible capacity
exists. It never waits solely for a stalled carrier replacement.
`adaptive_penalized` counts penalized carrier samples in status.

Set `adaptive_pacing = true` on either sending endpoint to enable optional
application-level pacing of resumable bulk data. It separates retransmission
pressure from RTT inflation and only limits fast senders with persistent
queue inflation. When a lossy path also has a persistent backlog, the sender
temporarily limits record payloads to 32,784 bytes to give control and credit messages
more frequent opportunities to run. Loss state decays and resets on rejoin.
Pacing sets TCP_NOTSENT_LOWAT to 64 KiB on eligible Linux data sockets unless
the host already uses a tighter limit. This leaves room for a full record.
Adaptive scheduling also samples quiet carriers in small pools. The sender
requests at most two milliseconds of delay per burst. Small messages
never accrue pacing debt. TCP congestion control remains active. Both options
default to false and use Linux TCP feedback. `pacing_waits` counts applied
sleep delays and `loss_record_turns` counts bulk records using the temporary
cap. Missing feedback allows normal sending. Pacing is local to each sender
and requires resumable framing. No wire negotiation is necessary.

The `Adaptive WAN benchmark` workflow compares the pinned main revision
and tuned placement plus pacing in four alternating matched pairs on
matched 200 Mbps netem workloads with 60 ms simulated RTT and 1%, 3%, and 5%
random loss. Both fixed four-carrier and elastic four-to-eight-carrier cases
use the same capacity configuration across variants. Each trial measures 30
seconds after five seconds of warmup, verifies bulk payloads and short
responses, and records rates, latency, failures, and carrier usage. Failed
short probes count at a 12-second deadline in the latency distribution.
Both options are experimental. Leave them disabled until a test on your route
shows a benefit. The [64 KiB trial](https://github.com/dr-hoseyn/WSSMux/actions/runs/52159048982)
compared commit `17c35bf` with `2d8a4a0`. With four carriers at 5% loss,
the median paired change was -6.5% for short-request P99 latency and -2.4%
for bulk throughput. With up to eight carriers the corresponding changes
were +1.9% and +15.2%. Four pairs per case are too few to predict a gain
on other paths. Compare both metrics and check error counts.

## Coordinated WAN preset

Enable `lossy_wan = true` on both peers and restart together. The preset selects version 2 (including when set to auto), enables striped download negotiation, and requests eight warm client carriers subject to explicit session limits and peer capacity. The server enables load-aware scheduling, adaptive pairing and an initial pairing trial per source. After three sustained transfers of at least 512 KiB, a measured gain of at least 25% allows up to seven of eight new eligible transfers to pair. Existing admission limits reserve healthy spares for other users. Set `stripe_first = false` to skip the initial trial. Resumable carriers default to 16,400-byte sends including room for smux headers and a 15-second read timeout in this profile. Smaller records add framing overhead and longer timeouts delay silent-path detection. Explicit pool, load_aware, stripe, stripe_adaptive, stripe_first and resume_read_timeout settings take priority. Version 1 conflicts with the preset. Set stripe to false on both peers to keep one lane per download. Adaptive pairing needs a spare after the pair, so allow at least three carriers for trials.

The server can request a spare in the background as an assignment uses the last idle carrier in a small pool. With one ready carrier and slow handshake setup, it allows up to 20 ms for simultaneous requests to arrive. Up to four requests in the burst can then wait for independent carriers for up to four seconds, capped at half their route budget. The server renews unanswered spare requests during that wait. Later arrivals can use the original carrier while the burst waits.

Set `wan_cold_burst = false` on a server with `lossy_wan = true` to skip this initial wait and use eligible carriers with room immediately, subject to the existing FIFO order. Spare requests still run in the background. Requests still queue when no eligible carrier has room. Multiple new connections can share the original carrier, so disabling the wait can increase contention under loss. The option defaults to true with the WAN preset and requires a server restart to change.

Budget additional sockets and memory. Test with your workload. TCP retransmissions can still delay ordered delivery. No WAN gain is guaranteed. Remove the new keys on both peers before downgrading.

## Manual settings

Set `version = "2"` on **both** WSSMux endpoints to try early response credit.
Replace existing keys. Leave TLS verification, tokens, routes and timeouts in place.
Check each file with `wssmux check --config FILE` and coordinate the rollout.
A v1-only peer cannot negotiate a pinned v2 session. Restore the previous version
settings on both ends to roll back. For new resumable data links between upgraded WSSMux peers, automatic negotiation prefers v2. Earlier automatic peers retain v1. A rejoin keeps its original version.

For concurrent users try `pool = 4` on the client and `sessions = 4` on both
ends. The extra TCP/TLS connections cost sockets, memory and heartbeats.
Independent carriers allow other users to make progress while TCP repairs
a loss on one carrier. With default settings a single stream stays on its original carrier.
See [striped downloads](STRIPE.md) for the experimental two-carrier mode.
Keep the smaller floor if traffic is mostly sequential.

The [throughput comparison](SPEED.md) starts with one ready carrier and
allows up to four. When a data handshake takes at least 80 ms, the server can
request several spares during a burst while its first request is outstanding. Keep `pool = 1` for this
on-demand behavior. A larger floor also gives the first burst more
carriers to choose from.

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
arrives later. No stream waits for other users to arrive.
The shared receive bucket still gates actual buffering. The first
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

## Concurrent retest

The previous implementation offered early credit to the first four streams.
The revised writer checks for a single live stream at dispatch. A wire test
registers three competing reservations between the first reservation and
its first write and checks that no early UPDATE goes out.

These [raw trials](../results/wan-retest.csv) compare release builds of
[main and the initial change](https://github.com/dr-hoseyn/WSSMux/actions/runs/50660152700)
with the [revised writer](https://github.com/dr-hoseyn/WSSMux/actions/runs/50661368441).
Base is d4731c8, old is 99b7e1d and new is 881e99e. The main executable
had the same SHA-256 in both builds. All runs used smux v2, 160 ms simulated
RTT, CUBIC, and the same 512 KiB response check. Times in milliseconds are
pooled across rounds, with nearest-rank p95. Negative changes mean lower
latency. N counts responses per build.

| Target loss | Users | Carriers | N | Base median | Old median | New median | New p95 | New vs base |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 0% | 1 | 1 | 21 | 332 | 174 | 175 | 180 | -47.3% |
| 0.1% | 1 | 1 | 28 | 412 | 645 | 327 | 1020 | -20.6% |
| 1% | 4 | 1 | 252 | 10274 | 10025 | 9814 | 15361 | -4.5% |
| 1% | 4 | 4 | 84 | 3533 | 3295 | 3536 | 5300 | +0.1% |
| 3% | 4 | 1 | 84 | 25395 | 25446 | 24917 | 33748 | -1.9% |
| 3% | 4 | 4 | 84 | 6582 | 7266 | 6990 | 9859 | +6.2% |
| 5% | 4 | 1 | 84 | 38229 | 37876 | 36920 | 46760 | -3.4% |
| 5% | 4 | 4 | 84 | 10225 | 10298 | 10406 | 14127 | +1.8% |

Each row in the CSV is one trial. Fields r1_u1_ms through r7_u4_ms are
the seven rounds in client launch order. Single-user runs leave the other
three user fields blank. Seeds were 43 through 45, plus 46 through 51 for
four users on one carrier at 1% and 42 for the 0.1% single-user check.
Each trial used an isolated network namespace. The baseline and old builds
started first, followed by the new build. Trials overlapped on one VPS.
Drop counts cover the entire trial, including setup and warm-up. Users on
one carrier share TCP congestion and their samples are correlated.

The earlier 6.5% slowdown with four users on one carrier at 1% did not
repeat consistently even on the old build. The new median was 4.5% below
base in this retest. The base, old and new builds saw 834, 809 and 784
drops respectively. The wire test establishes the credit behavior. The
timing difference alone cannot establish causation.

On one carrier the median improved at 3% and 5% but p95 increased from
32.0 to 33.7 seconds and 45.0 to 46.8 seconds respectively.
At 3% loss with four carriers, the new median was 6.2% higher than base.
At 5% with four carriers it was 1.8% higher. In both cases the new p95 was
lower. The larger differences between one and four carriers reflect the
existing pool configuration. Test the intended workload before rollout.
