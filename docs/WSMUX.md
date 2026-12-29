# WSMux without TLS

Keep the default WSSMux on public networks. WSMux exposes both control and
user data to observation and modification, including by an active relay.
Use it only on a trusted network or inside an independently encrypted tunnel.

## WAN N-E revision 2

The WSMux WAN preset keeps the warm pool and session ceiling. It
limits extra active lanes when users arrive together. An isolated
transfer retains WAN M partner selection. Two concurrent users can
each use a pair when primary loss pressure, peer penalty and queue
delay are absent. A partner uses a lane without counting as another
user. At higher occupancy new streams stay on one lane. Existing
pairs keep both lanes until they finish. The limit affects adaptive
pairing only and does not change user admission.

Linux peers with adaptive scheduling and pacing sample aggregate
traffic every 200 ms on both ends. When at least three senders each advance
by 256 KiB and reverse traffic reaches 512 KiB during a sample, they
share a replay read target of 8.25 MiB for uploads or 8 MiB for
downloads. Each sender gets a hint
between 768 KiB and 3 MiB. A smaller existing limit wins. The
per-sender minimum can make the sum exceed the target. Subsequent
samples recalculate hints. Outstanding replay data remains intact.
This policy does not change the wire format or require a new key.

When exactly two upload carriers are busy and reverse traffic stays
below 512 KiB per sample, each carrier delivering at least 512 KiB
gets a separate hint. It uses 1.1 times the acknowledged rate times
the minimum RTT, bounded to 4.25-8 MiB before existing limits apply.
Two busy carriers may belong to separate users. This is a traffic
heuristic, independent of how streams were assigned. A socket change
or invalid sample cancels the estimate. These changes apply to Linux
WSMux with the WAN preset and both adaptive options enabled.

## WAN N-C trial

The Linux WSMux WAN scheduler uses a temporary penalty for slow early
responses on unpaired streams. The request must contain 1أ¢â‚¬â€œ2048 early
bytes, the first reply chunk must fit in 2048 bytes and the carrier
must have a measured RTT. A wait beyond three seconds is ignored.
A penalty lasts four or eight feedback ticks and is cleared on socket
replacement. Backend time can affect the sample, so it only changes
placement preference for repeated short requests.

An adaptive stripe can also fall back to a single carrier when RTT
skew, loss or retransmission signals make the second lane risky.
Existing pairs keep the same byte order. No extra probes are sent.
These changes use the default preset and need no protocol extensions.

## WAN M

With the default WAN preset, WSMux keeps the warm pool of 24 and the
26-session limit. When at least four lanes are active, transport pressure
can increase the spare target by up to two within that limit. Existing
idle retirement still applies. Short requests give less weight to busy
queues. When selecting a second stripe, the server considers RTT skew,
recent retransmission and loss. It never reorders an established pair.

On a loaded sender, adaptive pacing limits replay payloads to 32 KiB,
or 16 KiB when the queue and loss signals coincide. Clean paths retain
their configured ceiling. Plain server replay frames of at least 4 KiB
use vectored writes directly from the ring. Client masking is unchanged.

A half-full receive bucket lowers the priority of a tracked carrier
for new assignments. Existing streams keep their receive credits and
backpressure behavior. A blocked reader can still delay existing streams
on that carrier.

After 30 seconds of stable control, the first fresh WSMux dial waits
20ط£آ¢أ¢â€ڑآ¬أ¢â‚¬إ“25 ms instead of 80ط£آ¢أ¢â€ڑآ¬أ¢â‚¬إ“100 ms. Failed attempts retain the normal
backoff. Authentication and generation retirement are unchanged.
These scheduling and retry changes use `wan_fast`. The unmasked write
optimization is independent of tuning.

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
After detecting a broken data carrier, it has up to 30 seconds to reconnect
to the same running server. Streams pause during recovery. Restarting a
peer or exhausting the recovery window can still end those streams.
Recovery requires the same server process. Loss of the control socket
retires its generation and drains healthy carriers. `control_resume = true`
requires WSSMux with TLS and fails configuration validation in WSMux.
A full receive bucket applies backpressure in WSMux. The 15-second
receive-stall stream reset is only enabled on WSSMux with TLS.
