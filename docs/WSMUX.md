# WSMux without TLS

Keep the default WSSMux on public networks. WSMux exposes both control and
user data to observation and modification, including by an active relay.
Use it only on a trusted network or inside an independently encrypted tunnel.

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
RTT skew, loss and recent delivery in both directions. A slower partner
can lose a tie to a better match. Unknown rates do not disqualify an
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

## Reading the status file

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
