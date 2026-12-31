# WSMux without TLS

Keep the default WSSMux on public networks. WSMux exposes both control and
user data to observation and modification, including by an active relay.
Use it only on a trusted network or inside an independently encrypted tunnel.

## Replay record sizing

The automatic WAN profile can send up to 65,504 already queued bytes in a
single record. It never waits for more data to fill a record. A loss signal
or a backed-up sender restores the existing pacing and record limits.
Local write timing also works without TCP feedback. Two writes of at least 2 ms without a fast bulk write between them, or one stall of at least 20 ms, restore the normal ceiling. Fast bulk writes gradually re-enable batching.
The `clean_record_bytes` status field reports the ceiling before pressure
adjustments. Manual tuning retains its configured limit. The on-wire
format, stripe boundaries, replay credit and TLS behavior are unchanged.

## Adaptive WAN scheduling

The default WSMux WAN preset retains 24 warm carriers and a limit of 26
sessions. A single user can take a pair. A second user may take another
pair when queues, loss and peer feedback are clear. Further requests can
still use a single carrier. A partner consumes a lane, not another user.
At four active lanes, transport pressure can request up to two more
spares within the session limit. Normal idle retirement still applies.

The server favors idle paths for small requests and reserves a preference
for the last two warm carriers. This is a soft preference, not dedicated
capacity. Recent retransmissions, slow early replies, peer feedback and
queue delay can override it. The scheduler compares healthy partners on
RTT skew, loss and recent delivery in both directions. Adaptive pairing skips silent carriers and
partners with a risk score of at least 12 (for example 140 ms RTT skew).
The existing 2 to 1 rate guard applies when both rates in a direction
reach 64 KiB/s. Unknown rates do not disqualify an
idle carrier. Existing pairs retain their fixed 64 KiB run order so
older peers can still reconstruct the byte stream.

On Linux with WAN mode, adaptive scheduling and adaptive pacing, the
server samples every 400 ms and the client every 200 ms. Three or more carriers advancing by
at least 256 KiB with at least 512 KiB of reverse traffic share a replay
read target of 8 MiB. A sender with sustained queue delay uses its share
of 7.5 MiB. Per-sender targets are bounded to 768 KiB through 3 MiB,
so their sum may exceed the target. If a sender slows, one previous
slot can count for one extra interval while at least two active carriers
and 128 KiB of reverse traffic remain.

Outside this duplex policy, two active senders on the server with less
than 512 KiB of reverse traffic use independent upload estimates. For
each qualifying sample the estimate gives one third weight to new
delivery and two thirds to history. If delivery improves while the unsent
queue shrinks and RTT does not rise, the new sample gets half weight. An idle sample, a changed socket
or invalid timing clears the estimate. The paired target applies only when
RTT rises or unsent data persist for two samples. It uses minimum RTT
and 20% headroom for a persistent backlog with low RTT, 10% for
a rising RTT, and no headroom after two inflated samples. Two severe
samples (at least 50% and 30 ms above baseline) reduce the target to 90%. It is
bounded to 4.25 through 8 MiB. Two unrelated uploads may qualify.
The smaller active limit wins. The sampler publishes a single result
per carrier and only limits new reads. It never shrinks pending replay.

After 30 seconds of stable control, the first fresh WSMux dial waits
20–25 ms. Retry delays grow up to two seconds. On a single WAN hub
the control dial is capped at four seconds and each data recovery dial
at three seconds, subject to a shorter configured timeout. Authentication is unchanged. Unmasked plaintext replay frames
of at least 4 KiB can use vectored writes. Client masking is unchanged.

### Detecting loss between requests

With fast WAN WSMux, health checks and payload probes, a received replay
record carrying at least 128 bytes opens a two-second window. On a
single hub, the clock starts before the user gets the reply. To account
for that delay, the client adds twice the TCP RTT or the recent Pong
budget, whichever is larger, capped at 320 ms extra. With neither
measurement available the window stays at two seconds. After
progress the client can check again in 160 ms during this window. A
pending active check keeps its 90 ms schedule. Pongs, ACK-only frames
and small control frames cannot renew the window. A check scheduled
inside it keeps its active timeout even if it fires just after expiry.

On a single hub, checks then run at 350 ms intervals for two seconds.
If the carrier still has open streams, the client can extend this phase
in increments of up to one second, for at most six extra seconds.
Without new payload the ordinary one-second idle interval always resumes.
During the transition,
measure the interval from the Ping request and leave at least 160 ms
after its Pong. A late reply never triggers back-to-back checks. Queued
bulk transfers keep a full idle interval from the last reply. This adds a few small
Pings between requests. Only fresh payload can restart the timers.
During this transition, verification may overlap at most the final
200 ms of the 500 ms idle Pong wait using a TCP RTT of 40–140 ms or, if unavailable, an observed Pong
budget. The migration still respects the original deadline and grace.
A partial frame, queued bulk data or congestion suppresses early verification.
Multiple hubs return directly to the ordinary idle interval.

Between requests, if at least half a replay credit step remains unacknowledged,
the client restores the ordinary deadline relative to the last progress.
This prevents an extra Ping queued behind bulk data from triggering a
premature replacement. A failed health check of the only hub coalesces
additional wakeups for 1.25 seconds. The regular check can still run sooner.

### Server-side placement during one-way loss

With the adaptive WAN scheduler and no client-style health checks on
the server, incoming Pings only confirm the direction toward the server.
After two seconds without a new replay acknowledgement or a matching
Pong, the server sends a numbered WebSocket Ping. After 500 ms without
confirmation the scheduler prefers another healthy carrier for new
streams. Existing streams stay attached. The server retries every two
seconds until a matching Pong or advancing replay credit restores the
carrier. This can add one small Ping and its reply per idle carrier
every two seconds. A stalled path remains a fallback when all other
carriers are full.

### Preparing a single-hub repair

On a fast WAN client with health checks, payload probes and resume enabled,
one isolated, active, silent carrier can start a TCP connection and OPTIONS
challenge if still silent after half the measured TCP RTT, bounded to
15 to 70 ms. Without a TCP estimate it waits 15 ms. It tries once per silence
episode using available handshake permits. The first successful public
challenge carries the authenticated probe. The other challenge may finish
while the original carrier is still in grace. The client checks it once
more before queuing for migration and cancels any unfinished work. It
never waits longer for a spare. If verification finishes before the second
dial is due, no extra link is needed. It sends no resume ticket until a
fresh payload has verified
the hub and the migration checks have passed. A changed credential
generation, another hub or a prepared link aged one second or more
requires a fresh dial. Existing replay limits and recovery cooldowns apply.

For this isolated repair probe only, the client offers
`X-WSMux-Probe-Push: 1` along with the 16384-byte probe request.
A supporting WSMux server echoes the offer and sends the binary sample
after the authenticated upgrade. This saves one round trip. The transfer
timer starts at the upgrade request and includes the response headers.
The dial timer then covers TCP and OPTIONS. Every payload byte and the
message boundary must still match. If either peer lacks the extension,
the client requests the sample with the usual binary frame after the
upgrade. Regular probes, TLS, control and data channels are unchanged.

On a single hub, the client allows 220 ms for a monitored Pong
between requests or on a replacement carrying replay data if neither
a TCP RTT nor a Pong time is available on that socket. Once either
measurement exists, the usual adaptive budget applies. This avoids
probing again just because a replacement socket has no timing history.

When a single hub has an active or recently active carrier and the TCP
RTT sample is 40 to 140 ms, the health probe can overlap the original
Pong wait. Verification starts after at least two RTTs, subject to the
140 ms floor, recent Pong measurements and the 500 ms ceiling. A partial
frame, send congestion or at least half a credit step of outstanding
bytes prevents this early start. The overlap gives no credit toward
the migration grace period. A matching Pong or advancing
acknowledgment during grace or permit acquisition cancels the pending repair.

For an immediate sample over 210 ms, expedited recovery requires
the full transfer within 200 ms, the dial between 0.8 and 3 times
the transfer, the sum within 420 ms and the round within 440 ms.
One exception covers a short initial OPTIONS exchange with no TCP RTT
estimate. If both the sum and the round fit within 230 ms, the dial may
take 0.7 to 0.8 times the transfer only when a second, independent TCP
and OPTIONS exchange takes within 10% of the full pushed transfer time.
The original Pong deadline and migration grace still apply.

If the sum exceeds 420 ms, a single hub can still qualify up to 500 ms
(520 ms for the whole round) when a second TCP connection completes its
challenge in the same round. Its dial duration must be within 20% of the
probe dial, excluding the intentional delay before opening the spare.
The socket RTT must be 80–125 ms, the probe dial 1.7–3.3 RTTs and the
transfer 0.8–1.5 RTTs. The 200 ms transfer limit and dial-to-transfer
ratio still apply. The client never waits for the spare to finish.

On Linux, two samples with persistent unsent data and slow drain while
TCP acknowledgements advance suppress acceleration. A queue with no
ACK progress alone cannot suppress a repair. With one hub, a verified
probe taking up to 500 ms can qualify when the measured socket RTT is
80–125 ms, the handshake takes 2.7–3.5 RTTs and the payload takes
0.85–1.3 RTTs. This accounts for a TCP connect in addition to the two
HTTP round trips. These are selection thresholds, not a recovery deadline.

## Reading the status file

For single-hub WSMux, compare increments of `standby_opened` (prepared
challenges) with `standby_taken` (used for a resume attempt). A transient
pause can leave an unused challenge and a closed handshake on the server.
Check `carrier_resumes` and `resume_failures` for the actual outcome.

For a timed repair of an active carrier, `repair_verification_ms` adds
the time from the start of the health round until the migration driver
handles the request. It includes scheduling delays. `repair_grace_ms`
adds the actual time spent waiting for late Pongs or replay credit before
queuing for a permit, including waits that end early. These counters do
not include time before the health round or measure application latency.

A matching Pong or advancing credit ends a pending wait. A new silence
episode invalidates the old request even on an idle carrier.
`repair_cancelled` counts requests discarded by the driver during grace
or permit acquisition, including ones already stale at the first poll.
Cancellation releases any permits held by the wait and does not count
as a queue timeout. An upgrade already in progress is allowed to finish.

The client accumulates proactive migration wait and dial time separately
in `migration_queue_ms` and `migration_dial_ms`. Compare deltas with
`migration_queue_timeouts` and `migration_dial_timeouts` over the same
interval. Concurrent waits overlap, so totals can exceed wall time.

The client counts replacement dial rounds in `resume_attempts`. Compare
it with `carrier_resumes` and `resume_failures` to distinguish retries
from failed recoveries. Both peers report `last_resume_ms` and
`max_resume_ms` from local detection to successful offset exchange.
These values exclude time spent detecting the outage. A longer recovery
window can retain stream buffers and carrier permits longer.

`upload_limited` and `duplex_limited` count carrier samples with an
active credit limit in the respective modes. These counters do not
measure dropped packets. The corresponding Prometheus counters end
in `_limited_samples_total`. Idle priority lanes in large managed
pools need a TCP query only every fourth interval. Active or congested
lanes remain eligible every interval.

### Investigating short pauses

Run the following on each endpoint with its own status path. The default
capture lasts 15 minutes. Keep the two outputs separate and compare the
timestamps with the observed pause.

```sh
python3 scripts/wsmux_watch.py /run/wssmux-client/status.json > client.jsonl
python3 scripts/wsmux_watch.py /run/wssmux-server/status.json > server.jsonl
```

Add --events for a compact log of changes in the delay, recovery,
standby, migration timing, queue and timeout counters. The first line establishes a baseline.
A snapshot unchanged for over three seconds emits one `stale` event. Publication resumes with a fresh baseline.
The event's `state` object reports lifecycle changes and changes to total, current, recovering and
retiring carrier counts even when no counter increases.
Process replacement and counter resets start a new baseline. A delay
timestamp is included only when a new delay was recorded.
A gap of more than three seconds between observed status timestamps
adds `sample_gap_s` even when no counter changed. A delayed observer,
late status write or system clock change can also produce this gap.
Compare `reconnects`, `data_fallbacks` and `carrier_resumes` on both
ends before attributing a burst of replacements to a single carrier.
The server's `control_timeout` counts assignment timeouts while no
control is available. It does not count every lost control connection.

The status file counts events lasting at least 750 ms. `last_delay`
records the most recent kind, duration in ms and completion time in Unix
milliseconds. These process-wide samples cannot identify an application.

* `slow_probe_recoveries` counts monitored carrier Pings confirmed after
  750 ms or longer by a Pong or advancing replay credit. The timer starts
  when the Ping is queued and includes writer delay. Look for `probe` in
  `last_delay`. Several carriers can report the same network interruption.
  A replaced socket can increase `carrier_resumes` without confirming a Ping.
* `slow_ack_recoveries` counts resumed cumulative replay credit after
  sustained outstanding traffic. This measures a gap in progress, not TCP RTT.
* `slow_carrier_writes` counts delayed payload writes on a physical lane.
* `slow_first_replies` includes backend time for sampled small exchanges
  with early request data. This sample alone cannot identify a tunnel fault.

The fast adaptive WSMux sender lowers the placement priority of a lane
for three seconds after a slow write or ACK recovery. This affects new
assignments on the server. An existing stream stays on its current lane.
The penalty clears on socket replacement. A single slow reply does not
trigger a migration. Compare changes in these counters with reconnects,
switches and carrier resumes before attributing a pause to failover.

### Fast WAN lane selection

At low occupancy, fast WAN mode in WSMux and WSSMux normally checks
single-lane performance after three paired downloads with the same lane
consistently ahead. Each sample needs at least 512 KiB and 300 ms.
At 64 KiB run boundaries the receiver counts queues of at least 128 KiB
on each lane, skipping the first run on each. A difference of at least
two counts indicates a lead. Balanced large pairs reset the streak.

A paired download of at least 2 MiB and 300 ms can trigger a solo
probe on the next eligible request. The net lead must cover at least
75% of the sampled cycles with no opposing streak. The receiver must
spend at least half the transfer waiting for data and at most a quarter
waiting on local writes. Only one concurrent request gets the probe.
The server can move its reservation to the leading carrier before opening
the stream if that carrier is still healthy and idle in the same generation.
A running transfer keeps its original lane order.

Uploads have their own history. When both directions carry at least
512 KiB, an upload at least twice as large as the response defers an
early solo trial until the ordinary upload comparison is available.
After measuring both modes, the server also considers the sum of the
estimated upload and download times for the last observed sizes.
A faster combined pair can override a download-only preference for solo.
This estimate assumes sequential transfers. Concurrent requests, clients
behind one NAT and changes in request size can bias the prediction.

A persistent lead gets an early recheck after the first two measured
solo completions. The usual retry cadence remains about once per eight
measurements. A lead expires after 30 seconds or when its carrier
disappears. A balanced large pair on that carrier can also reopen a
trial for another source. The carrier holds only a counter. Each listener
retains separate per-IP histories. If a solo rate falls to half its prior
value or less and the pair was at least 25% faster than the new rate,
the latest sample replaces the old solo estimate immediately.

In adaptive WSMux a clean spare can outrank a second carrier with recent
retransmissions. The minimum idle count still applies. The download
placement penalty now needs another 256 KiB within a four-second
window to renew. Occasional small replies cannot keep it active forever.

### Reproducing pauses locally

Build with cargo build --locked and use Python 3.11 or later. Run
tests/wsmux_failover.py for an isolated failed probe, transient delay,
black holes, an unavailable hub and one-way loss. The isolated carrier
test stalls one busy uplink while fresh connections and the backup stay
healthy. It checks a 256 KiB plus 17 byte payload, the following exchange,
the backend connection count, route stability and exactly one resume. The proxies keep TCP
open and the tests compare echoed payloads byte for byte.

Run `python3 tests/wsmux_failover.py --downlink 305 --gap-ms 320` to
keep one stream active for five minutes, wait 320 ms after a verified
exchange, then suppress all hub-to-client bytes on that physical socket.
Other sockets continue working. The log reports the bytes observed in
the reverse direction during the gap and separate times to verify the
first 2048 bytes and the entire response. Omit 305 for a quick check.
The one-second regression threshold applies to the short-gap test.
A gap longer than the two-second window may miss that threshold.

The late_ping test holds one Ping on an active connection and releases
it after the next request while dropping all subsequent uplink bytes.
A delayed Pong must not reset that request's active check to idle.

The asymmetric test sends 2 KiB every 80 ms while dropping all replies
on one carrier. The partial-frame test stops forwarding a large read after
256 bytes. Both verify the recovered payload, a subsequent exchange, one
resume and an unchanged backend connection count. The temporary pause
cases withhold a frame tail for 270 ms and 1.25 seconds. The short case
must keep its original socket. The longer case must resume once without
opening another backend connection. These tests also cover an unavailable
backup and a single hub. Run `python3 tests/wsmux_failover.py --isolated-only`
for the active-carrier subset. The one-second regression limit allows
for local scheduling jitter. Compare the printed times with the 500 ms
performance target.

Use `python3 tests/wsmux_failover.py --delay-ms 25` for one failed uplink
on a single hub with 25 ms added per direction after pool startup.
The proxy queues chunks in order and also delays new dials at the
application layer. OS scheduling can extend the delay. This model does
not reproduce WAN TCP timing, retransmissions or bandwidth limits.

Run `WSSMUX_BIN=target/debug/wssmux python3 tests/wsmux_repeat.py` to
drop four successive active uplinks with fresh traffic between repairs.
The fourth repair should use the normal grace. The second test drops
the replacement before sending any fresh reply, checking that replay
alone cannot authorize another expedited attempt.

Run `python3 tests/wsmux_failover.py --pause-after 305` to warm up one
connection for just over five minutes before injecting the temporary pause.
Run `python3 tests/wsmux_failover.py --delay-ms 50 --gap-ms 900` to
drop the downlink after 900 ms of quiet with 50 ms of propagation in
each direction. Without `--gap-ms`, the delay test drops the uplink.
To check open streams across the transition, repeat with gaps of 4400,
4700, 5000 and 7000 ms. Use 12000 ms to check the idle interval after
the extension expires. Compare the uplink byte count during each gap.
Use `--delay-ms 50 --gap-ms 2700 --brief-downlink` to hold the response
for 350 ms and verify the original connection survives without migration.
To exercise cancellation while the client waits for a late reply, run
`python3 tests/wsmux_failover.py --delay-ms 25 --gap-ms 5000 --release-on-probe`.
The proxy restores the original path 30 ms after seeing the pushed upgrade
response. Check for exactly one cancellation, no resume request, no queue
timeout and a complete echo on the original backend connection. This test
depends on finishing verification during the grace period.
Run `python3 tests/wsmux_failover.py --delay-ms 25 --gap-ms 5000 --late-primary`
and repeat with `--late-spare` to delay the first and second OPTIONS replies
in separate runs. The proxy releases the selected reply 30 ms after the
probe response. Both runs should use two new connections, a single probe
upgrade and a single resume, with no duplicate backend connection.

For a control without injected failure run `python3 tests/wsmux_scroll.py`.
The pause is deliberate. Neither test establishes a periodic network fault.

Run `python3 tests/wsmux_throughput.py /path/to/original /path/to/candidate`
to compare unthrottled loopback speeds. The script alternates both builds,
uses four runs per build and verifies 32 MiB in each direction per run.
Download and upload rates include opening the stream and verifying bytes.
Use binaries compiled with the same profile and compare medians.

Add `--loaded` to run four 32 MiB streams in parallel in each direction.
While they run, the test opens one short connection at a time, verifies a
2 KiB response and waits 10 ms before the next request. The `short_ms`
array includes connection setup. The rate counts only the 128 MiB of bulk
data and stops when the last bulk stream finishes. Repeat with both binary
orders to check for drift. The first argument always gets the label
`original`, so swap the labels back before combining reversed runs.

Run tests/wsmux_mixed.py for twelve 1 MiB downloads with a concurrent
2 KiB reply during each. The proxy delays large reads on every carrier
except the one that served the warm-up request. Set BALANCED=1 to
delay that carrier too. Throughput excludes the gaps between downloads.
These timings depend on local scheduling and socket buffering.
Set DOWNLOADS=40 and CHECK_STRIPING=1 to check each steady state.
Use CHANGE_PATHS=1 DOWNLOADS=48 CHECK_STRIPING=1 to switch from equal
paths to a faster primary and back during one run. The test allows one
slow transfer to detect the return to equal rates.

Run `python3 tests/wsmux_failover.py --control-hold 7` to delay replies
on the control socket during an isolated data failure. Repeat with
`--control-hold 14` to exceed the 12 second lease. Only the latter
should reconnect and switch hubs. Both cases require exactly one
data repair. The long case verifies an existing and a new user after
the switch. Use `--pool-stall` to freeze all existing sockets on both
routes after the first repair while allowing fresh TCP connections.
The expected total is one repair plus the configured pool size.
The first-reply measurement covers only the initial data failure.

Run `python3 tests/wsmux_failover.py --previous /path/to/old/wssmux`
to check both upgrade orders. Upgrade clients first for faster detection
of a silent carrier. The original client still uses its older timeout.

Run tests/wsmux_scroll.py for a longer single-hub check. It uses a
persistent 1 KiB exchange, new 4 KiB requests and 256 KiB bursts for 390
seconds by default. Change --seconds and --delay-ms to select the duration
and relay delay per read. It reports p99, maximum latency and counts of
requests taking 750 ms or more. Each workload also records the maximum
and count of requests taking at least 500 ms per minute. Minute zero starts
with the workload. A request crossing a boundary belongs to its start
minute. Completed windows appear in the log as the next minute begins.
The final JSON includes the last partial minute. The relay delay is applied to individual
reads, so this is not a calibrated WAN or a specific application workload.

## Reverse TCP admission during recovery

With multiple WSMux hubs, the client pairs the first two hubs even with a
long dial budget. TCP handshakes can overlap. WebSocket upgrades remain
serial. Each candidate must answer the WSMux nonce challenge before
competing for the upgrade. A TCP accept alone cannot displace the first
candidate. After 750 ms (or sooner with a short budget), a waiting
candidate that passed the challenge can take over. A challenge response
does not guarantee that the authenticated upgrade will succeed.

The initial control connection must complete any negotiated map exchange
within the same dial budget. If the map exchange times out and the pair
fails, the client can retry the other route once after 250 ms inside
that budget. This gives a shared server time to release the abandoned
control reservation. Route failures distinguish the challenge, WebSocket
and map exchange stages. No user data is sent during route selection.

With the default drain setting, an unexpected control close leaves
the old data listeners up for another 250 ms so that already dispatched
opens can arrive. Shutdown and authorization cancellation interrupt
that wait. No application bytes are retried. For three seconds after
control reconnection the default backend start rate is limited to
1024 per second. An explicit `backend_rate` disables this adjustment.

Check `control_queue_full` (no generation) separately from
`data_queue_full` (current generation present) and per-map refusals.
`assignment_us_max` measures accept to successful carrier assignment.
`backend_us_max` measures local prelude processing through successful
backend connect. They have separate sample counts (`assignment_count`,
`backend_count`) and exclude failed attempts. Do not add the two maxima
to estimate the latency of a single connection.

## Setup

1. Build this revision on both endpoints. Start with the [server](../configs/wsmux-server.toml)
   and [client](../configs/wsmux-client.toml) examples. They forward server
   loopback port 8080 to client loopback port 9000. For separate hosts, use
   the server's private hub address, set `allow_plaintext_remote = true` on
   both peers and restrict hub ingress to the client. A non-loopback hub
   or backup requires this setting.
2. Generate a unique token with `openssl rand -hex 32` and securely install
   the same 64 hexadecimal digits in both token files (mode 0600 or 0400).
   Rotate older tokens that do not meet this format on both peers before
   restarting into the new configuration.
3. Set `protocol = "wsmux"` on both ends. Remove `ca`, `cert`, `key`, `tls`
   and `leaf_sha256`. The HTTP Host header uses the IP and port of the
   selected hub or backup. The client can set `name` to replace the host
   part while keeping the selected route's port.
   The default WAN preset enables [adaptive striping](STRIPE.md) for
   compatible peers in both directions. Use `manual_tuning = true` to
   retain the example pool and session counts.
4. Validate and restart both peers. Run the server first, then probe and start
   the client. The examples use the packaged systemd runtime directories
   for status. For a foreground run, set each `status_file` to a distinct
   JSON path in an existing private directory writable by that process.

```sh
wssmux check --config configs/wsmux-server.toml
wssmux server --config configs/wsmux-server.toml

wssmux check --config configs/wsmux-client.toml
wssmux probe --config configs/wsmux-client.toml
wssmux client --config configs/wsmux-client.toml
```

Run `wssmux status --config configs/wsmux-client.toml` and check the
`protocol` field. To restore TLS, restore the TLS settings on both endpoints,
remove `allow_plaintext_remote` and omit `protocol` or set it to `"wssmux"`.
There is no automatic downgrade.

## Compatibility and recovery

Each connection starts with an HTTP OPTIONS challenge before WebSocket
upgrade. This adds one round trip. Both requests must reach the same peer
on the same TCP connection. The peers exchange HMAC proofs derived from a
fresh server nonce, the WebSocket key and the request path. The shared
token stays off the wire. This custom handshake requires two compatible
builds and provides no integrity protection for subsequent frames.

In WSMux, `version = "auto"` selects smux v2. [Automatic recovery](RESUME.md)
is negotiated for both smux versions. The request proof includes the
resume offer and the reply proof covers the issued ticket. Tickets are
visible on the wire. The client must authenticate each new connection.
After detecting a broken data carrier, it has up to 90 seconds in WAN mode (otherwise 30 seconds) to reconnect
to the same running server. Streams pause during recovery. Restarting a
peer or exhausting the recovery window can still end those streams.
Recovery requires the same server process. Loss of the control socket
retires its generation and drains healthy carriers. `control_resume = true`
requires WSSMux with TLS and fails configuration validation in WSMux.
A full receive bucket applies backpressure in WSMux. The 15-second
receive-stall stream reset is only enabled on WSSMux with TLS.
