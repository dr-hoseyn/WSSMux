# IP backup and recovery

All IPs must terminate on the same logical WSSMux server and share its certificate identity, token and control state. A backup can specify a port or inherit the primary port. Use brackets around IPv6 with a port. Up to 32 unique socket addresses including the primary are retained in order. The client dials IPv4-mapped IPv6 addresses over IPv4, so `192.0.2.1:443` and `[::ffff:192.0.2.1]:443` share one route. Different ports and native IPv6 scope IDs remain distinct. Ordered dialing is the default.

## Spreading new data carriers

With two independent paths to one process, try this client configuration in addition to the existing hub and backup addresses.

```toml
sessions = 2
pool = 2
spread_routes = true
health = true
```

Allow at least two sessions on the server. Its existing `load_aware = true` option can distribute new streams using observed carrier load. A smaller `per` limits how many streams can share one TCP connection at the cost of reduced total admission capacity. A single carrier can still stall all its streams during loss.

The first warm dial starts on the control address. Until the first health round completes, dials rotate evenly. After that, smooth weighted round robin favors reachable routes with lower scores. Scores are floored at 1 ms, weights are inversely proportional to score and the ratio is capped at 8 to 1. Failed probes exclude a route from initial selection. With health disabled all addresses participate. If none respond, the preferred address starts the next attempt. A failed dial round still advances the retry route. Ordered fallback can use any configured address. Traffic shares depend on demand and on health-driven migration. A resume round ends recovery early if all configured routes reject the ticket. If some routes fail transiently, the client can use the remaining recovery window.

All state and open TCP sockets remain local to the owning process. After a restart clients reconnect and applications must open fresh streams. Use application-level checkpoints for long transfers that must survive restart. No data is automatically replayed to a fresh backend.

## Moving established WSMux carriers

With health enabled (the client default), a resumable WSMux carrier can
move to the preferred address of the same server while its streams stay
open. This works in both directions between IPv4 and IPv6. The control
peer stays connected. Check `route_load` for current carriers and streams
per address. `preferred` alone does not confirm that data has moved.

The best reachable candidate must also win the normal preference policy.
For multi-hub WSMux, a failed check on a previously reachable path gets
one confirmation after 75 ms before publication. A successful confirmation
replaces the failed observation. With fast WAN health monitoring, an
idle WSMux client requests a Ping after one second. Receiving a record
with at least 128 payload bytes brings the next check forward to within
90 ms. Monitored sockets put a four-byte sequence number in each Ping.
Only a matching Pong or advancing replay credit confirms progress. A
matching Pong cannot defer a check triggered by data received after
its Ping. The counter restarts on a new socket and peers echo the
payload using the existing WebSocket control frame format. A stream
of incoming requests can continue even while the reply direction fails.

If a frame stops mid-read for 90 ms, the client can also request a Ping
while keeping that same read pending. A Pong cannot interrupt a WebSocket
frame, so continued partial reads allow more time. With payload checks
enabled an active Ping waits for the larger of four times TCP RTT
and twice the measured Ping to Pong time, bounded between 140 and
500 ms. Without measurements the wait normally starts at 140 ms.
On a single hub it starts at 220 ms between requests or on a
replacement carrying replay data. The allowance
from earlier Pongs decays by a quarter per confirmed sample and resets
on socket replacement. Idle Pings wait 500 ms.
Missing confirmation triggers a health round. After a round with a silent
carrier, further alerts coalesce for 500 ms, or 1250 ms if verification
of the only configured hub failed.
The existing read deadline stays in force. The client can interrupt a normal round once to check the silent
route with a shorter timeout based on recent handshake range and payload
time, bounded by 500 ms and the configured probe timeout. For a silent
route the confirmation gets at least 1500 ms, capped by probe_timeout.
If the sampled carrier has
started receiving again at that point, the same pending confirmation
may use its full configured timeout. A slow or missing Pong alone never
disconnects the stream.

One old latency spike does not count as consecutive evidence. For multi-hub
WSMux, after a newer faster measurement the client excludes a single peak
of at least 200 ms and at least three times every other successful handshake
from the reported mean and jitter. Loss accounting and the raw five-sample
history remain intact. A challenger triggers a fresh payload comparison
on the next round when payload probing is enabled. Emergency checks
triggered by a silent current route reset its performance streak when
the check succeeds. Several quick checks during a brief delay cannot
substitute for scheduled performance comparisons.

After a confirmed failure, occupied carriers and silent warm carriers can
prepare a replacement as soon as a usable alternative is preferred.
A draining generation remains eligible only while its carrier has live
streams. A migration does not reopen admission or change the generation's
absolute drain deadline. Other idle carriers in the current generation and
slower paths still require two consecutive rounds.
Qualifying signs include a mean handshake latency at least 40 ms and 25%
above the candidate, a 40 percentage point probe failure gap, or at least
128 ms of estimated queue delay with a 96 ms gap and a score over 1.5 times
the candidate's score. These are route observations, not packet loss counters.
Disabling health disables this proactive migration.

A payload timeout triggers a new payload check on the next round. While
another usable address exists, the timed-out address cannot lead weighted
placement or win the health preference. It remains available for fallback.
WSMux control redials and carrier rejoins retain their usual first address
unless the latest health round disqualified it and has a usable alternative.
A path can still carry traffic during detection. The client does not
force a return to a recovered primary of similar quality.

At most six migrations can prepare or synchronize at a time. At most
two can originate from idle carriers. Waiting for permits and dialing
each have a separate budget of min(dial, 3 seconds). After switching from an unusable
WSMux address to a usable one, the client schedules the next health round
after 500 ms. Without another failure switch the configured interval
resumes. The original socket continues carrying traffic during preparation.
The existing ticket and offset exchange preserve the logical carrier.
If the new socket fails after admission, normal recovery applies.
All addresses must reach the same server process. WSSMux over TLS and
legacy carriers without resume tickets retain their previous behavior.

### Repairing one carrier on the preferred hub

With fast WSMux, health checks and payload probes enabled,
a missed Pong prompts a fresh probe to the same address. An incoming
Ping from the server does not confirm the client uplink. A Pong or
advancing replay acknowledgement does. Existing sockets stay open
while the probe verifies a new connection can return the test payload.
Only silent carriers are eligible for repair. Normally the client waits
750 ms and checks again after queueing. For the active carrier that was
already silent when verification started on the preferred hub, the
client credits up to 500 ms of that round against the wait. This requires
a fresh payload on the same hub and no reported send congestion. Ordinary
repair still waits at least 250 ms after verification and rejects an
outdated silence episode. Idle draining carriers remain excluded.

One active silent carrier on the preferred hub can recover before
unrelated backup checks finish. This requires a fresh payload and dial
within 210 ms and a result within 230 ms of starting the round. With
only one configured hub, the usual limits extend to 420 and 440 ms when
the handshake takes between 1.5 and 4 times the payload round trip.
Pushed samples use separate timing checks. A corroborating spare
challenge can allow up to 500 ms combined and 520 ms for the round.
See [single-hub repair](WSMUX.md#preparing-a-single-hub-repair)
for the timing conditions and exceptions.
This allows for both the challenge and upgrade without accepting an
isolated payload stall. Reported send congestion blocks expedited
repair. The TCP RTT must be unknown or at most 60 ms for multiple
hubs and 140 ms for a single hub.
The client gives the old socket at least 95 ms from the start of the round
to recover, overlapping this wait with verification. It checks the silence
episode again after waiting for permits. An expedited dial starts a
ten-second cooldown on that logical carrier. If the replacement exchanges
offsets and the peer acknowledges bytes beyond the original replay tail,
the cooldown can end 1.25 seconds after attachment. A failed dial,
offset exchange alone, Pong, or replay alone cannot shorten it. Each
logical carrier allows at most three expedited attempts in any rolling
ten-second window. Ordinary recovery remains available throughout.
A temporary pause longer than the grace can therefore cause a same-hub
resume. The backend stream stays open. No sub-second bound applies to
network delays, admission queues, full route outages or failed probes.

If the peer cannot confirm payload transfer, ordinary recovery timers
continue to apply. The same repair works with or without backup addresses.
If the preferred address still passes a fresh payload check, the client
can replace just the stalled socket on that address. Healthy carriers
remain on their existing sockets. Each request records its intended
destination and whether it is a same-address repair. A preference change
while waiting for permits invalidates requests for the former destination.

## Detection and validation

`control_silence` changes only the local receive deadline with negotiated 3-second control heartbeats. It accepts 7–12 seconds and defaults to 12. Try 9 on stable paths and monitor reconnects. Legacy deadlines, data heartbeats and resume timers stay unchanged. Background probes use `probe_timeout` independently of `dial`, even when the latter is shorter.

The Linux CI suite exercises independent probe budgets, warm pool placement, fresh traffic after a server restart and striped transfer recovery over separate routes. The manual Lab workflow with `resume=true` reports cumulative CPU ticks, RSS in KiB and open descriptors at 100, 500 and 1000 users, then samples both processes during a soak. The soak input for that mode is 1–900 seconds. For a longer local run use `python3 tests/resume_soak.py 3600` with test fixtures, a release build and psutil installed.

## Ordered mode

The client starts with the primary. Each control, probe command or data dial has one dial budget. [Multi-hub WSMux](WSMUX.md#reverse-tcp-admission-during-recovery) and control rejoin try the first two addresses as a pair. This pair gets the whole remaining budget for two addresses or half for longer lists. For other attempts, addresses are tried sequentially when each has at least one second, in adjacent pairs otherwise. A final unpaired route gets the remainder. For ordinary short budgets, the first pair can receive up to one second of guaranteed time while reserving half for later routes.

Within a pair, the second handshake starts after 20% of the pair budget (at most 150 ms), or immediately on failure. For the first control rejoin pair, the delay is half the pair budget capped at 750 ms. WebSocket upgrades are serialized. Once the second candidate is ready (including the nonce challenge for multi-hub WSMux), the first yields after two thirds of its remaining budget, capped at 750 ms for multi-hub WSMux. A fast failure leaves unused time for later attempts. Too many routes in a small budget can cause false failures. A new data connection starts with the selected address, tries alternatives on failure and leaves working carriers alone. The server may continue assigning new streams to an existing carrier.

After a fully failed control round the first address rotates unless primary_first is enabled. Data retries independently rotate after all routes fail and return to current preference on success. Rotation cannot recover a path if every route consumes its full share and the dial budget is too short.

Control loss retires the generation. With both peers upgraded, healthy data carriers keep existing work within the configured drain and idle deadlines. If all carrier slots are busy, new users wait for a free slot and can hit route_timeout. Capacity pressure alone does not evict an active carrier. By default the next cycle starts at the address after the last connected hub. Set `primary_first = true` on the client to start every control reconnect at the configured hub. For an IPv4 primary and IPv6 standby, keep health enabled to detect slow paths. Set `health = false` only for ordered fallback without background probes. After at least 30 seconds of stable control, the first reconnect waits 20–25 ms for WAN WSMux and 80–100 ms otherwise. Startup failures and further retries use a jittered backoff starting at 400 ms, capped at two seconds for WAN or multi-hub WSMux and ten seconds otherwise. Time spent trying to connect or cleaning up does not count. A recovered primary does not preempt a healthy backup control connection. The negotiated 3-second control heartbeat uses a 12-second silence limit. Older server connections use a 100-second client limit. Data heartbeat negotiation enables 4-second keepalives and a 12-second threshold sampled periodically, with receive backpressure protection. Detection of a silent path differs from an immediate socket close. With [negotiated recovery](RESUME.md), a replacement socket can continue the same logical carrier. Legacy data sockets still lose their streams on failure.

With `control_resume` enabled, either peer can detect a broken control socket
while data carriers still serve existing streams. During the handoff, that
peer reports `peer = null` in its next status snapshot and
`wssmux_control_connected` drops to zero. Both `ready` and `tunnel-ready`
require a live control peer. A successful replacement restores the peer
address and increments `reconnects` once.

### When only data handshakes fail

A dial still tries all backups within the same budget. If every route fails, all floor and on-demand tasks share a retry delay for this control connection. The delay progresses through 250 ms, 500 ms, 1 second and 2 seconds. At most one new retry starts per cooldown while failures persist. Dials already in flight are not revoked. A data session must remain stable for two seconds to clear the cooldown on the next reservation. Tasks already sleeping can wait until their previously scheduled wake. This limits repeated failed handshakes at the cost of up to two seconds of extra retry delay after a sustained outage. A successful backup handshake does not trigger a penalty.

With logging enabled, failed route attempts emit `route_failure` at counts 1, 2, 4, 8 and so on per address. The event includes the address, stage (TCP, TLS, pin check, upgrade queue or WebSocket), reason and elapsed milliseconds. Raw errors, request paths and credentials are omitted. Cancelled contenders do not count as failures.

## Automatic payload timing

The client monitors routes by default. Both peers enable payload timing unless an existing configuration explicitly sets `probe_payload = false`. A client with `health = false` still uses ordered dialing without background probes. Older peers that omit the negotiated payload continue to use reachability checks.

On the first round and every 3 rounds thereafter for multi-address WSMux (every 12 rounds otherwise), the client requests a 16 KiB response on each route, including idle routes, when both peers agree on `X-WSSMux-Probe-Bytes: 16384`. Other rounds check connectivity only, except that a route whose previous probe failed requests a fresh payload so its recovery immediately restores the transfer measurement. A route that cannot negotiate payloads still gets connectivity checks. The client verifies the full response within the probe timeout. A truncated or invalid response fails the probe. If the upgrade succeeds but the payload times out, the background check records a reachable route and sets `probe_transfer_timed_out`. A manual probe still requires the full payload when negotiated.

Multi-address WSMux refreshes all payloads after the first indication of degradation. When a usable measured alternative exists, a transfer of at least 350 ms that takes at least twice as long and at least 200 ms longer receives a 350 ms score penalty. The migration policy also treats that gap as impairment. Both paths still need to negotiate the payload for this comparison.

At the default five-second interval, the nominal payload cost is 90 MiB per route per day for multi-address WSMux and 22.5 MiB otherwise, plus framing and handshake traffic. A control reconnect restarts the cadence; recovered paths can add extra payload probes. The measurement includes startup and round-trip time. Status retains the latest `probe_transfer_ms` between samples and marks newly measured values with `probe_transfer_fresh`. A timeout clears the measured time and retains the timeout flag until the next payload round or failed probe. A failed probe or missing negotiation on a payload round clears both fields. When all reachable routes have a measurement or timeout, the score includes up to 250 ms of transfer time. A timeout adds 250 ms.

## Health mode

Each cycle probes all addresses concurrently using the configured TLS identity, optional pin and token on /probe. Reverse proxies must pass that path unchanged. The rolling five most recent attempts per address determine mean authenticated upgrade time and population standard deviation in milliseconds. Failed attempts determine the loss percentage. This does not measure individual IP packets. A failed latest attempt makes the route temporarily ineligible.

Base score = mean RTT + 2 times jitter + 20 times loss percentage. Active data carriers add up to 250 ms of estimated queue delay. For each direction we compare the sum of recent bytes per second on active carriers per address, excluding retired connections. A rate of at least 64 KiB/s adds the estimated extra time for 64 KiB compared with the fastest reachable sample in that direction, capped at 100 ms. Idle paths keep their probe score. These are passive, demand-dependent measurements. They cannot establish spare bandwidth on an unused path. Lower wins. A reachable incumbent is retained until the same challenger improves by at least 15 percent on three consecutive cycles. A failed incumbent may yield immediately to a reachable candidate. No reachable alternatives leaves the preference unchanged. A change affects future carrier dials; control rejoin also prioritizes reachable paths from the latest completed health round before other fallbacks. Preference changes alone do not move running streams. History resets on control replacement. Retained defaults reproduce BackPack's preference rules with a rolling window instead of bursts. No WAN calibration has established better constants.

|Client key|Default|Range|
|---|---:|---:|
|interval between completed rounds|5|1 to 3600|
|probe_timeout per background check, independent of dial|3|1 to 60|
|improvement in percent|15|1 to 99|
|streak of qualifying wins|3|1 to 100|

Read peer for control, preferred for the ordered policy, attempts for ordered handshakes, data_fallbacks for successful alternative data dials and health for active probe samples. Health is null during disconnection and until the next complete probe round. Reloading a changed policy wakes the monitor, cancels incomplete probes, resets the streak and starts a fresh round. Completed samples in the rolling history are retained for the same control generation. Control reconnects and preference switches are separate counters. When health=false, there are no background probes and no RTT history. The tests use real IPv4 and IPv6 loopback relay paths and synthetic scoring sequences.

## Route measurements

[Linux release benchmark](https://github.com/dr-hoseyn/WSSMux/actions/runs/50918202885/job/157179955888) at 6d7e36f, three passes on one runner. The table reports medians per metric. Sixteen open echo connections each transferred three 512 KiB payloads, checked byte for byte. Throughput counts one direction only. Latency is the 95th percentile of 100 sequential 64-byte echoes before bulk traffic. CPU seconds cover bulk transfer. RSS is a post-transfer sample summed over the participating service processes.

| Mode | Mbps | p95 ms | CPU s | RSS MiB |
|---|---:|---:|---:|---:|
| Ordered | 64.64 | 2.526 | 0.22 | 34.62 |
| Spread | 119.79 | 2.547 | 0.21 | 34.82 |

Two separate loopback proxies each scheduled up to 8 MiB/s per direction. Both modes used two warm v2 carriers and disabled health probes. Spreading used both budgets and improved aggregate throughput by 85%. Shared bottlenecks or dissimilar paths may give different results. Ordered placement remains the default.

When the primary silently stopped forwarding, median time to observe a control reconnect in the client status file dropped from 12.05 s to 8.04 s with `control_silence = 8`. Snapshot refresh is once per second. The 12 s default preserves existing jitter tolerance. These measurements do not establish an optimal timeout for a WAN.

Reproduce the native comparisons on an isolated Linux runner with `sh fixtures/generate.sh`, `cargo build --release --locked -p wssmux` and `python3 -B -u tests/route_bench.py`.

A separate unrestricted loopback comparison tested keeping application sockets in external processes. Direct WSSMux reached 2478.42 Mbps at 30.08 MiB RSS and 0.13 CPU seconds. The additional processes with one lane reached 1043.44 Mbps at 115.36 MiB and 0.52 CPU seconds. Two lanes using two independent tunnel pairs reached 925.60 Mbps at 142.91 MiB and 0.64 CPU seconds. This prototype preserved connections across tunnel restarts but added deployment and resource costs. It was removed. The [historical comparison script](https://github.com/dr-hoseyn/WSSMux/blob/6d7e36f888e70f238891945ffc1898d0472b3841/tests/compare_owners.py) records that experiment.

The server accepts one control owner. A successor may take over after 1.5 heartbeat intervals without a control message (4.5 seconds between current peers). The server checks again after upgrade. A failed upgrade leaves the old owner in place. The normal control timeout still applies when no successor connects.

Up to eight pending slots are reserved for the last 64 authenticated IP addresses. The cache starts empty after a server restart. A changed address needs a public slot. Shared addresses can still compete for reserved slots.


## Concurrent backend retries

For a group of backend destinations, the client coordinates first attempts
to unknown members and members returning from cooldown. Concurrent callers
prefer another available member while a probe is in flight. If all candidates
are under test, a caller waits for a result for at most 50 ms or one eighth
of its remaining budget, whichever is shorter. It may then proceed independently.
Last-resort fallback remains available. Cancellation releases the probe.

A first-choice retry after cooldown gets at most 500 ms when a previously
connected alternative exists. The initial cold dial retains its original
budget. A destination consistently slower than the probe budget can remain
a fallback while another member works.
