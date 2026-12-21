# IP backup and recovery

All IPs must terminate on the same logical WSSMux server and share its certificate identity, token and control state. A backup can specify a port or inherit the primary port. Use brackets around IPv6 with a port. Up to 32 unique socket addresses including the primary are retained in order. There is no load balancing.

## Ordered mode

The client starts with the primary. Each control, probe command or data dial has one dial budget. When each remaining address has at least one second, attempts run sequentially with equal shares of the remaining budget. Below that threshold, the client tries adjacent pairs. The second TCP/TLS handshake starts after 20% of the pair budget (at most 150 ms), or immediately on failure. The first ready peer gets the first WebSocket upgrade. Upgrades are serialized, with a third of the remaining time reserved for the second peer if the first stalls. Only the first pair can receive extra time, up to one second while reserving at least half the budget for later pairs. Subsequent pairs split the remainder evenly. A final unpaired route gets the remainder. For 32 addresses and a 10-second budget, the first pair gets one second. A fast failure leaves unused time for later attempts. Too many routes in a small budget can cause false failures. A new data connection starts with the selected address, tries alternatives on failure and leaves working carriers alone. The server may continue assigning new streams to an existing carrier.

After a fully failed control round the first address rotates unless primary_first is enabled. Data retries independently rotate after all routes fail and return to current preference on success. Rotation cannot recover a path if every route consumes its full share and the dial budget is too short.

Control loss retires the generation. With both peers upgraded, healthy data carriers can finish existing work until drain_seconds expires or capacity pressure forces retirement. By default the next cycle starts at the address after the last connected hub. Set `primary_first = true` on the client to start every control reconnect at the configured hub. For IPv4 primary and IPv6 standby, use an IPv4 hub, an IPv6 backup and `health = false`. After at least 30 seconds of stable control, the first reconnect waits 100 ms. Startup failures and further retries back off from 400 ms to 10 seconds. Time spent trying to connect or cleaning up does not count. A recovered primary does not preempt a healthy backup control connection. The negotiated 3-second control heartbeat uses a 12-second silence limit. Older server connections use a 100-second client limit. Data heartbeat negotiation enables 4-second keepalives and a 12-second threshold sampled periodically, with receive backpressure protection. Detection of a silent path differs from an immediate socket close. In-flight TCP streams cannot migrate.

### When only data handshakes fail

A dial still tries all backups within the same budget. If every route fails, all floor and on-demand tasks share a retry delay for this control connection. The delay progresses through 250 ms, 500 ms, 1 second and 2 seconds. At most one new retry starts per cooldown while failures persist. Dials already in flight are not revoked. A data session must remain stable for two seconds to clear the cooldown on the next reservation. Tasks already sleeping can wait until their previously scheduled wake. This limits repeated failed handshakes at the cost of up to two seconds of extra retry delay after a sustained outage. A successful backup handshake does not trigger a penalty.

With logging enabled, failed route attempts emit `route_failure` at counts 1, 2, 4, 8 and so on per address. The event includes the address, stage (TCP, TLS, pin check, upgrade queue or WebSocket), reason and elapsed milliseconds. Raw errors, request paths and credentials are omitted. Cancelled contenders do not count as failures.

## Optional payload timing

Set `probe_payload = true` on both peers and enable client health monitoring. After an authenticated upgrade the client requests a 16 KiB binary response on each route, including idle routes, when both peers agree on `X-WSSMux-Probe-Bytes: 16384`. The client checks the entire response within the existing probe timeout. A truncated, invalid or late response fails that probe. The client probe command also verifies this exchange when negotiated.

Set client `probe_every = 12` to request a payload on the first completed monitoring round and every twelfth round thereafter. Other rounds still check connectivity and report a null transfer time. The default is 1. This setting does not affect a manual probe. At a five-second interval, a value of 12 reduces the nominal daily payload per route to 22.5 MiB. A control reconnect restarts the cadence.

At five-second intervals with the default cadence this adds up to about 270 MiB per route per day plus framing. The sample includes a request round trip and startup effects. It measures short transfer time, not sustained bandwidth. Status reports `probe_transfer_ms`. Only when all reachable routes return samples does each score include up to 250 ms of transfer time. Leave this option disabled on metered links or with strict probe deadlines.

## Health mode

Set health=true on the client. Each cycle probes all addresses concurrently using the configured TLS identity, optional pin and token on /probe. Reverse proxies must pass that path unchanged. The rolling five most recent attempts per address determine mean authenticated upgrade time and population standard deviation in milliseconds. Failed attempts determine the loss percentage. This does not measure individual IP packets. A failed latest attempt makes the route temporarily ineligible.

Base score = mean RTT + 2 times jitter + 20 times loss percentage. Active data carriers add up to 250 ms of estimated queue delay. For each direction we compare the sum of recent bytes per second on active carriers per address, excluding retired connections. A rate of at least 64 KiB/s adds the estimated extra time for 64 KiB compared with the fastest reachable sample in that direction, capped at 100 ms. Idle paths keep their probe score. These are passive, demand-dependent measurements. They cannot establish spare bandwidth on an unused path. Lower wins. A reachable incumbent is retained until the same challenger improves by at least 15 percent on three consecutive cycles. A failed incumbent may yield immediately to a reachable candidate. No reachable alternatives leaves the preference unchanged. A change affects future carrier dials only. No pool teardown or stream replay. History resets on control replacement. Retained defaults reproduce BackPack's preference rules with a rolling window instead of bursts. No WAN calibration has established better constants.

|Client key|Default|Range|
|---|---:|---:|
|interval between completed rounds|5|1 to 3600|
|probe_timeout per upgrade, also bounded by dial|3|1 to 60|
|improvement in percent|15|1 to 99|
|streak of qualifying wins|3|1 to 100|

Read peer for control, preferred for the next data dial, attempts for ordered handshakes, data_fallbacks for successful alternative data dials and health for active probe samples. Health is null during disconnection and until the next complete probe round. Reloading a changed policy wakes the monitor, cancels incomplete probes, resets the streak and starts a fresh round. Completed samples in the rolling history are retained for the same control generation. Control reconnects and preference switches are separate counters. When health=false, there are no background probes and no RTT history. The tests use real IPv4 and IPv6 loopback relay paths and synthetic scoring sequences.
