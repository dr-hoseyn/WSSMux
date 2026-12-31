# Long RTT and lossy links

## Carrier congestion control

In manual mode, set this top-level TOML option on the sending peer. Set it on both peers to select BBR for both directions.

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
a live bulk queue, and asks for up to four warm spares when eligible capacity
exists. It never waits solely for a stalled carrier replacement.
`adaptive_penalized` counts penalized carrier samples in status.

With adaptive scheduling, the server can request additional carriers under
concurrent load. The speculative limit is the active assignment count plus
two below 16 assignments or four from 16 onward, clamped to 8 through 32. The client and server session limits still
apply. For example, a client with `pool = 8` and `sessions = 18` can grow
beyond its warm pool. A limit of eight prevents that growth. More carriers
use additional sockets and memory and can lower throughput during warm-up.
Other growth policies and the non-adaptive scheduler are unchanged.
The delay filter rounds toward the latest sample so repeated small changes
affect placement and an idle path can return to zero.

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
are enabled by WAN 9 and use Linux TCP feedback. `pacing_waits` counts applied
sleep delays and `loss_record_turns` counts bulk records using the temporary
cap. Missing feedback allows normal sending. Pacing is local to each sender
and requires resumable framing. No wire negotiation is necessary.

### Interactive load under bulk traffic

When fast WSMux recognizes a repeated short request, it adds a placement
penalty for a carrier with both an active download and a live queue.
An idle carrier or an unqueued download gets no extra penalty. This
changes only the ranking of eligible carriers for a new request.

An adaptive server may request up to four warm spare connections for
16 assigned lanes when the peers have capacity. Existing session limits
still apply. These are shared spares, not dedicated lanes. An idle carrier
discounts old queue measurements. Slow and deprioritized carriers still
rank behind healthy candidates. For steady high concurrency, compare
`pool = 16` and `pool = 8` on a client with `sessions = 18`. More warm
connections consume file descriptors and memory even when unused.

On Linux with both `lossy_wan` and `adaptive_scheduler`, each loopback
application socket requests a 128 KiB receive buffer (normally 256 KiB
including Linux accounting). This bounds local queuing at the cost of
disabling receive autotuning on that socket. Remote application sockets
and the actual WAN carriers retain their existing receive settings.

### Adaptive WAN memory and throughput

When both `lossy_wan` and `adaptive_scheduler` are true on a sender, its
replay window uses the larger of the normal limit and half the per-carrier
receive allowance, capped at 4 MiB minus 132 KiB of batch headroom. This
can raise medium windows and lower very large ones. With explicit BBR
and adaptive pacing on this profile the cap instead rises to 8 MiB minus
132 KiB. Allocation is on demand per active carrier. Outstanding data is
never discarded. The sender waits for acknowledgments at the limit.
Queues above 512 KiB grow in 512 KiB steps. Existing wakeups can trim an
idle outgoing queue even when incoming transfers continue.

On Linux, explicitly selecting `carrier_congestion = "bbr"` together with
`adaptive_pacing = true` requests up to 4 MiB of SO_SNDBUF on eligible
data sockets. Linux doubles the request for accounting. The change is
skipped if the effective amount would not exceed the current socket size
and the host TCP autotuning ceiling, or if those limits cannot be read.
A successful request replaces automatic send buffer sizing on that socket.
This can increase kernel memory under saturation. Compare memory.current
and the sock field in memory.stat as well as process RSS. Neither the host
sysctl values nor the control socket are changed.

The Linux GNU build enables mimalloc via the default `compact-heap` feature.
Use `--no-default-features` to disable it on GNU.
The allocation profiler takes precedence on GNU. The compact build
requests immediate purging unless a purge or reset delay is set. To apply
the small-page policy before allocator initialization, launch with
`MIMALLOC_ALLOW_THP=0 MIMALLOC_ARENA_EAGER_COMMIT=0`. Test with the same
offered rate, concurrency and pool size on both versions. Idle RSS and
kernel memory at full throughput may differ from the fixed-rate result.

The `Adaptive WAN benchmark` workflow compares the pinned main revision
and tuned placement plus pacing in four alternating matched pairs on
matched 200 Mbps netem workloads with 60 ms simulated RTT and 1%, 3%, and 5%
random loss. Both fixed four-carrier and elastic four-to-eight-carrier cases
use the same capacity configuration across variants. Each trial measures 30
seconds after five seconds of warmup, verifies bulk payloads and short
responses, and records rates, latency, failures, and carrier usage. Failed
short probes count at a 12-second deadline in the latency distribution.
Compare both options on your route before a fleet rollout. The [64 KiB trial](https://github.com/dr-hoseyn/WSSMux/actions/runs/52159048982)
compared commit `17c35bf` with `2d8a4a0`. With four carriers at 5% loss,
the median paired change was -6.5% for short-request P99 latency and -2.4%
for bulk throughput. With up to eight carriers the corresponding changes
were +1.9% and +15.2%. Four pairs per case are too few to predict a gain
on other paths. Compare both metrics and check error counts.

## Coordinated WAN preset

In manual mode enable `lossy_wan = true` on both peers and restart together. The preset selects version 2 (including when set to auto), enables striped download negotiation, and requests eight warm client carriers subject to explicit session limits and peer capacity. The server enables load-aware scheduling, adaptive pairing and an initial pairing trial per source. After three sustained transfers of at least 512 KiB, a measured gain of at least 25% allows up to seven of eight new eligible transfers to pair. Existing admission limits reserve healthy spares for other users. Set `stripe_first = false` to skip the initial trial. Resumable carriers default to 16,400-byte sends and a 15-second read timeout in this profile. With explicit BBR and adaptive pacing, the default send limit is 65,504 bytes. The sender does not wait to fill this limit. Under sustained loss, pacing can reduce it to 32,784 bytes. An explicit resume_record_bytes setting overrides the default. Smaller records add framing overhead and longer timeouts delay silent-path detection. Explicit pool, load_aware, stripe, stripe_adaptive, stripe_first and resume_read_timeout settings take priority. Version 1 conflicts with the preset. Set stripe to false on both peers to keep one lane per download. Adaptive pairing needs a spare after the pair, so allow at least three carriers for trials.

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
a loss on one carrier. With manual tuning and striping off a single stream stays on its original carrier.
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


## TLS data recovery

On a data rejoin with TLS channel binding the client can send its cumulative
receive position with the upgrade. A matching echo permits the client to omit
its separate offset frame. The server still sends its position after admission.
The normal replay bounds apply before any bytes are discarded. Without a
negotiated offset both sides use the original frame exchange. Control sessions
and the challenge-based WS transport keep their existing behavior.

The Rust structs Options, Negotiated and Socket now include rejoin_offset.
Add rejoin_offset: None to exhaustive literals when updating dependent code.


## Fast WAN defaults

WAN 9 applies to all listeners when a peer starts, including existing
configurations with conflicting values. Upgrade both ends together. The
profile selects mux v2, automatic workers and worker ceiling, 26 sessions,
automatic per-session sizing, a client pool of 24, and control resume on TLS.
It enables adaptive download and upload pairing, initial trials, load-aware
placement, adaptive pacing and scheduling. Cold burst waiting is off.
BBR is probed on a local socket. If unavailable, the automatic socket policy
is used. The replay limit is 65,504 bytes with BBR or 16,400 otherwise.
The read timeout is seven seconds. No host congestion setting is changed.

At low occupancy both WSSMux and WSMux use transfer history to decide
whether to try a second lane. After the first two 64 KiB runs, the receiver
counts run starts with at least 128 KiB queued on each lane. A difference
of two or more in either direction indicates possible imbalance. Three
consecutive qualifying transfers with the same lane ahead trigger a
single-lane comparison if no solo sample exists. Only one such probe can
be in flight per source history. Concurrent requests remain eligible for
pairing. The low-occupancy policy keeps a pair when its measured rate
matches or exceeds the solo rate. This affects new transfers only.

On long TLS paths with adaptive scheduling, at least 12 carriers and
striping, consecutive non-overlapping ordinary assignments rotate
their starting slot by one. This keeps one previously used lane when
both paths remain equally eligible. Overlap resets the rotation. The
first carrier's RTT must be at least 80 ms, using handshake duration if
RTT is unavailable. Health and queue penalties still take priority. The
last two slots remain reserved on ties for short requests. This may warm
more socket buffers than repeatedly choosing the same pair.

This can increase idle socket counts and memory use. Existing v1 peers
may fail to connect. Set `manual_tuning = true` on upgraded peers to use
legacy settings, custom limits or the examples below. Older binaries may
reject the new key. The file, endpoints, authentication, TLS policy,
access rules and user limit remain unchanged. Restart after switching modes.

Example for manually tuned peers with BBR:

```toml
manual_tuning = true
lossy_wan = true
wan_fast = true
carrier_congestion = "bbr"
adaptive_scheduler = true
adaptive_pacing = true
```

With stripe negotiation enabled, this profile enables upload striping by
default. The server may attempt a second lane when occupied lanes, including the new
primary, do not exceed one third of the configured session count (bounded to 8-12). Existing admission, health
and spare requirements still apply. The limit affects additional trials,
and the existing adaptive tests can still select a pair above this limit.
A quiet workload can occupy two lanes even for a short request. Disable
striping with stripe = false on both peers if needed.

On Linux with adaptive pacing, two successive elevated RTT samples can
reduce new replay input to 105-125% of the recent ACK rate times minimum RTT.
The default margin is 15%. A rate at or above 48 MiB/s gets 25% unless
the latest RTT excess reaches the greater of 20 ms and one third of the
minimum RTT. In that case the margin drops to 5%.
This hint is bounded between 2 and 8 MiB and cannot raise the original
limit. It never removes queued data. Missing or stale samples clear the hint.
An updated socket starts without an inherited hint.

The read timeout defaults to 7 seconds instead of 15, with the original
replay checks and recovery deadline. This can cause unnecessary reconnects
on long stalls. Set resume_read_timeout = 15 to keep the prior timeout.
In manual mode explicit settings override preset values. Set wan_fast = false to return
to the previous pairing policy for this preset. The comparison used pool = 24 and sessions = 26
on the client and wan_cold_burst = false on the server.


## Shared relay and scheduling changes

The bulk buffer pool now has 24 permits per process. A striped tail fitting
a normal read skips the bulk permit. The bounded adaptive spread target
rises to 32 with up to four spares, subject to the negotiated session cap.
Recent loss is included in idle tie-breaking. An RTT-based replay limit
also requires an unsent queue of at least 16 KiB in one of the two samples.

After three completed small transfers (at most 32 KiB in each tracked
direction), the scheduler prioritizes interactive traffic. In fast WAN
mode with a configured ceiling of at least 12 sessions, a lone request
can still use a spare companion if the download history has no sustained
solo advantage. The response size is unknown when the stream opens.
This can spend a second slot on a small response. A larger transfer resets
the short history for its direction. Existing bulk and slow trials still apply.

Adaptive WAN pools normally limit speculative pairing to the first two
concurrent users on healthy lanes. TLS can add a third pair if both earlier
pairs are active, the third primary shows no pressure and at least 18 healthy
idle carriers remain before pairing. When busy paths rank equally in a pool
of 12 or more, ordinary requests prefer sharing a single striped lane over
sharing a full transfer. In large striped pools, ordinary
placements avoid the last lane more strongly than the penultimate lane.
The reserve is a preference. It can yield when other paths are full or
impaired. Protecting short requests can extend a busy download batch.

In manual mode explicit settings take precedence. Keep lossy_wan = false on a pinned
version 2 peer if the WAN preset is unwanted. Other relay changes are
shared and do not require a separate flag.

### Queue feedback and idle capacity

Linux samples TCP feedback every 200 ms on the client and 400 ms on the server. The replay hint needs two elevated
RTT samples on the same connection. The threshold is the larger of 6 ms
and one twelfth of minimum RTT on the client. On the server it is the larger of 9 ms and one eighth of minimum RTT. The existing progress and unsent-data
checks still apply. The limit affects only new input to the replay queue.

Adaptive placement increases the cost of sharing a carrier with a bulk
download. With at least 12 live carriers, adaptive WAN pairing leaves two
eligible idle carriers for new traffic. This is a placement preference,
not a reservation. The warm floor stays at 24. Extra carriers may remain
open until they close or the control generation changes.

### Short flows and busy paths

Repeated small transfers prefer the last two warm carriers. Their ranking
accounts for RTT, recent retransmissions and current assignments. With
Linux fast WAN, a new retransmission on the same socket affects placement
for five server polling periods (about two seconds). Adaptive pairing
also considers recent rates in both negotiated directions.

In either direction, crossing 32 KiB clears that direction's short-flow
streak immediately, even if the transfer later resets. Rate history still
requires a completed sample. Later short calls can build a new streak
while a bulk stream remains open.

Fast WAN tracks the ACK rate when at least 64 KiB remains unsent in
consecutive samples. A drop below half a baseline of at least 8 MiB/s
lowers the carrier's priority for new streams. Existing streams stay on
their carriers. Idle samples and socket replacements clear this baseline.

Adaptive pacing uses a queue drain threshold of one third of minimum RTT,
bounded to 20 to 60 ms. During sustained RTT inflation with at least twice
that much queued work, the sender allows 25% headroom above the observed
ACK rate instead of 50%. Loss pressure disables rate pacing. The separate
RTT-based replay limit can still restrict new reads.

### Standby TLS connections

A fast WAN client with one TLS hub and resumable framing can prepare a
spare after at least 1 MiB of traffic between samples (normally 100 ms).
It checks the same certificate and pin as a regular dial. Only data
recovery on the same hub and credential generation can claim the spare,
within three seconds of dial start. Ticket validation and replay checks
still apply.

Under sustained load a refresh can begin after 2.4 seconds. The previous
spare remains available until replacement or expiry. Allow for one spare
socket, temporary overlap during refresh, TLS work and pending server
handshakes. An eligible unused spare finishes as a payload-free probe.
To disable fast WAN behavior, set `manual_tuning = true` and
`wan_fast = false`.

Client status reports `standby_opened` and `standby_taken`. A claim can
still fail during upgrade. Check `carrier_resumes` and `resume_failures`
to confirm recovery.

## WSMux progress and latency diagnostics

With WAN fast mode and adaptive pacing, WSMux and WSSMux check cumulative ACK
progress when the outstanding payload reaches 512 KiB or fills a smaller
replay window. This also covers a pending frame write and an application
that has stopped supplying new data.
After four seconds without advancement it can rejoin once at that offset.
For a blocked frame, the byte threshold only arms the check. If the
cumulative ACK advances at a check, the writer keeps the same frame and
checks again four seconds later, even below the threshold. The original
13-second deadline still caps the entire write. These checks do not bound
end-to-end application recovery time.
The normal replay and offset checks apply. The limit prevents repeated
early rejoins against a slow reader. Check `replay_stalls` alongside
`carrier_resumes`, `resume_failures` and per-route traffic. This guard
does not diagnose idle streams, smaller pending transfers or slow but
continuously advancing acknowledgments.

In this mode a TLS receiver can also detect a silent bulk transfer.
After at least 512 KiB of new payload on the current attachment and a
record of at least 8 KiB, two seconds without read progress trigger a
Ping. If the session still has active streams, another two seconds of
silence can start recovery. The same read stays pending during the probe.
Control replies disarm the bulk check. Idle sessions retain the ordinary
read timeout. Slow or severely delayed links can still trigger unnecessary
recovery. Upgrade both ends to cover both traffic directions.

With adaptive scheduling and pacing on Linux, a single busy WSMux
download sender with little reverse traffic can trim its existing window
hint to 110% of estimated bandwidth times minimum RTT (1 MiB floor).
The sender retains the larger of two consecutive smoothed delivery
estimates from the same socket. Each interval needs at least 512 KiB
of ACK progress. A missing estimate prevents this extra reduction.
This requires two samples with at least 64 KiB unsent, RTT inflation of
at least 20% and 12 ms, and no new retransmissions. It never raises a
smaller hint. Duplex and multi-sender traffic retain their existing caps.

Linux sender feedback keeps the last socket cookie and retransmit count
across skipped polls. Rate and pacing calculations require consecutive
samples. With four or more busy duplex senders, two consecutive samples
with RTT inflation of at least 50% and 24 ms reduce the shared target to
6 MiB before per-carrier limits apply. Under substantial reverse traffic,
the WSMux client can expand the download cap by half when both RTT
samples are clean. With eight or more active senders the server reduces
the upload cap by one eighth under pressure. The existing replay budget
remains the ceiling. For two upload lanes with stable RTT and persistent
backlog the target rises from 120% to 130% of the estimated bandwidth-delay
product. These directions assume the forwarding listener is the ingress.

For a bidirectional benchmark, pair independent upload and download
listeners or validate both directions on one full-duplex connection.
iperf3 3.20 assigns direction by connection order in `--bidir` mode.
Parallel carrier setup can change accept order. Investigate zero receive
counts with a byte-verified transfer before attributing them to a stall.
