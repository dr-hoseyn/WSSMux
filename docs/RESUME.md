# Automatic data carrier recovery

WSSMux keeps both endpoint TCP sockets, the existing smux parser, stream IDs,
flow control and half-close state in memory while replacing a data socket.
Recovery covers all streams on the affected carrier. Each lane of a striped
transfer recovers independently. An outage still pauses traffic.

## Negotiation and ownership

No configuration changes are needed. On authenticated binary
data upgrades with admission and data heartbeat support the client offers
`X-WSSMux-Resume: 1`. The server replies with version 1 and a random
192-bit ticket encoded as `1.<base64>`. If either peer lacks support, the
original smux v1 or v2 wire format remains in use. Mixed peers can transfer
data but cannot preserve a broken carrier.

To reconnect the client repeats the authenticated upgrade with its ticket.
The server accepts only an existing in-memory registration. The client
requires the same ticket back. Never log or expose the header. The ticket
does not replace authentication. WSSMux requires certificate verification
and TLS exporter binding. In WSMux both the resume offer and the server
ticket are covered by the challenge proofs. The ticket is visible on the
wire and cannot authenticate a new connection by itself. Use a protected
path because subsequent control and data frames remain unprotected.
One session task owns both offsets. It drops the old reader and writer
before attaching another socket. Only one replacement can queue per carrier.
The registry entry disappears with its session. A replacement uses the
existing carrier slot and cannot create a new backend connection.

## Data records

After admission each side sends one eight-byte binary message with its next
expected inbound byte offset. The initial offset is zero. Offsets are unsigned
64-bit big-endian numbers. Subsequent binary messages contain a send offset,
the cumulative next expected receive offset and up to 65,536 smux bytes.
An empty body conveys credit without provoking another acknowledgement.
A blocked local enqueue can publish the opposite direction's ACK immediately.
Receive progress advances only after enqueue. While delivery or replay credit
is blocked, the writer can send a header-only record every two seconds.
A blocked TCP socket still delays subsequent frames on that connection.

The receiver transfers ownership of a complete record to a single-slot queue
and advances the committed offset before yielding. If interrupted while the
queue is full, the entire uncommitted record can be sent again. Reconnection
starts at the committed offset, including inside a smux frame. Offsets
outside the retained range cannot resume. The application never redials a
target or reconstructs a request from an incomplete stream.

## Resource and time limits

Both directions use the same per-carrier replay threshold. Take the largest of
one quarter of receive credit clamped to 64 KiB through (8 MiB minus 132 KiB), half of receive credit
capped at 1792 KiB, and receive credit minus 1 MiB capped at 3 MiB.
At 32 MiB of credit the threshold grows from 4 MiB to 8060 KiB per direction.
At 4 MiB of credit either direction can buffer 3 MiB. Across 256 saturated
download carriers the change from 1.75 MiB can cost another 320 MiB.
Memory is allocated on demand. The sender can limit individual records
with `resume_record_bytes` while still accepting full-size records.
One additional
smux batch can cross the threshold. A full window applies backpressure.
The window is shared by all streams on that carrier. Budget additional
memory for container capacity, reusable record buffers, the selected
smux batch and TLS. These allocations are separate from receive credit.

The sender reads batches directly from the smux scheduler and completes
them only after the last write or confirmation on a replacement. Reverse
traffic carries cumulative acknowledgements. With no reverse traffic, a
64 KiB advance triggers a standalone acknowledgement. This fits the
smallest replay window. Heartbeats also carry smaller advances.

After two seconds without a record the reader requests a WebSocket ping.
A pong confirms liveness. The read deadline (`resume_read_timeout`) defaults to five seconds (15 with `lossy_wan`), including the
probe wait. Each nonempty binary fragment renews this deadline. Time blocked on the local mux queue is excluded. A slow or
congested link can trigger a replacement. The WAN default gives a probe queued behind a data frame extra time within the read budget. Data writes
retain their 13-second deadline. The client
tries the next configured address first, then rotates through the same
logical server's routes. Failed replacement rounds share a jittered retry delay of 250 ms to two seconds, cleared by a successful replacement. Recovery gets up to 90 seconds after detection on WSMux with `wan_fast` and 30 seconds otherwise. Upgrade both peers to benefit from the longer window. Each dial round shares the remaining recovery time across routes, even when the configured `dial` is longer.
A round ends recovery early when every configured route rejects the ticket.
A rejection from one route leaves recovery active if another route could
not be reached or timed out.
Each peer must send exactly eight bytes for its offset. A failed offset exchange does not reset the recovery deadline. If a stream is still waiting for its FIN after 30 seconds and the carrier is recovering, the stream gets one extension of up to 30 seconds. Carrier failure or stream reset ends the wait immediately.

Idle trimming and expiry of a fixed generation drain deadline send WebSocket
close code 4430 when possible so the peer can release its slot immediately.
During a normal generation drain, both sides send a DONE smux NOP after
local relays finish. They allow up to two seconds for this final exchange
within the existing drain deadline so a peer can consume a queued FIN.
The dialer closes first after both DONE markers. If the exchange times out,
either side can initiate the close. Both paths use code 4430 when possible
to prevent a redundant recovery attempt. Code 4430 also ends the session
during the initial or replacement offset exchange. The logical smux
heartbeat allows 120 seconds on WAN WSMux and 60 seconds otherwise, and the existing generation drain deadline,
half-close rules, application timeouts, shutdown and capacity limits still
apply. Fresh assignments skip a carrier while it is reconnecting.

Both processes must remain alive. A restart, expired state, a drain deadline
or closed TCP endpoint can end a stream. A backup running a different
server process cannot resume a carrier owned by the original process.
There is no persistent replay store. A successful
resume acknowledges bytes accepted into the peer's mux input, not an
application transaction or durable storage.

Status counts only connected transports in the carriers, current_carriers
and retiring_carriers fields. Disconnected sessions appear separately as
recovering_carriers. Their slots, streams and buffered bytes still count
toward the same limits until recovery or expiry. A retiring generation
remains in `retiring_generations` while any of its sessions is connected
or recovering, even when `retiring_carriers` is zero.

Status reports `carrier_resumes` for successful replacements and
`resume_failures` for drivers ending in an unrecovered error. Control
reconnects are counted independently. See `tests/resume.py` for multi-stream
cuts, fallback between addresses, simultaneous control loss, half-close,
silent-path detection and mixed-version transfers.
