# Keeping TCP sessions across WSSMux restarts

Use this optional mode when the application cannot reconnect after a tunnel restart. Two long-lived Python 3.11+ processes own the end sockets. Each server/client pair in between is independently replaceable. The existing Rust wire format and default installation behavior stay compatible.

```text
                             server A == WSS == client A
                            /                           \
user TCP <--> gateway ======                             ====== anchor <--> target TCP
                            \                           /
                             server B == WSS == client B
```

Only new connections accepted by the gateway benefit. A connection originally accepted by a WSSMux server cannot be adopted retroactively. Maintain one gateway and one anchor for the lifetime of a connection. Routes may cross different machines. A shared VIP that randomly directs connections to different anchors will interrupt recovery.

## Example

1. Run two independent WSSMux pairs with their own control connections, credentials and status files. The existing `backups` list remains for addresses of **one** server. Here both clients run on the target host, with separate units or process supervisors.
2. Set server A's mapping to `map = ["192.0.2.10:7100=127.0.0.1:7200"]` and server B's to `map = ["192.0.2.11:7100=127.0.0.1:7200"]`. Replace the documentation addresses with real private interface addresses. Set `allow = ["127.0.0.1:7200"]` on each client. Disable proxy headers on these mappings. When clients live on different hosts use a reachable private anchor address in all three places.
3. Keep the application on port 9000. Install the socket owners from the same revision. The installer copies the script and systemd template without starting them. Only these services require Python. Ensure `/usr/bin/python3` is at least 3.11 with TLS 1.3 support.
4. Provision dedicated PEM trust roots for each role, a server certificate with SAN `anchor.internal`, a separate gateway client certificate and their respective private keys. Give the service account read access to its own files. The anchor accepts client certificates issued by its configured CA. Use a dedicated CA restricted to authorized gateways. The gateway checks the anchor name and certificate chain. This extra mutual TLS layer spans every route. Restrict access to the raw gateway listener as you would the target service.

Example `/etc/wssmux/continuity-anchor.env` on the target host

```sh
OPTIONS="--listen 127.0.0.1:7200 --target 127.0.0.1:9000 --ca /etc/wssmux/gateway-ca.pem --cert /etc/wssmux/anchor.pem --key /etc/wssmux/anchor.key --grace 30"
```

Example `/etc/wssmux/continuity-gateway.env` on the user-facing host

```sh
OPTIONS="--listen 127.0.0.1:8080 --route 192.0.2.10:7100 --route 192.0.2.11:7100 --name anchor.internal --ca /etc/wssmux/anchor-ca.pem --cert /etc/wssmux/gateway.pem --key /etc/wssmux/gateway.key --lanes 2 --grace 30"
```

Start `sudo systemctl enable --now wssmux-continuity@anchor` on the target host and `sudo systemctl enable --now wssmux-continuity@gateway` on the entry host. Use `journalctl -u wssmux-continuity@gateway` to inspect startup. The units have independent lifecycles. Keep them running while replacing WSSMux processes. To roll back, drain application traffic before stopping the owners and restoring direct mappings.

## Scheduling and limits

- One lane is the default. New streams rotate across the configured routes. A failed lane retries alternatives with a delay from 200 ms to 2 s. Each connect attempt has a five-second budget. Two lanes require two distinct addresses and distribute frames across both routes by outstanding frame count. A surviving lane takes over unacknowledged frames. Earlier data still has to arrive before later bytes can be delivered.
- This is separate from native smux Stripe. Start with native `stripe = false` on both pairs. The two-lane option adds a second stream per user. Size both pairs for all users during failover. If unrelated streams must never share an outer TCP connection, use `per = 1` and enough sessions on both sides of each pair. This increases connection and memory costs.
- Each direction has at most 16 outstanding 32 KiB frames. Each owner may retain up to 512 KiB of outgoing payload and 512 KiB of incoming payload per application connection, plus socket, TLS and runtime buffers. Set `--limit` on both owners (default 256 sessions). A full window backpressures the local reader. The fixed window and extra TLS processing can limit throughput.
- The anchor binds a random session ID to the gateway certificate and opens one fixed target after confirmation. Sequence numbers cover data and half-close frames. The receiver reorders frames, ignores duplicates and acknowledges after a local socket write and drain. This offers no application transaction or durability guarantee.
- Idle lanes send heartbeats every two seconds. A frame read or write drain exceeding eight seconds retires that lane. After all lanes disconnect, `--grace` bounds detached state on each side (1–600 seconds, default 30). Application timeouts can expire first. The session is lost if an owner restarts, the application socket closes or the host fails. Unknown IDs are rejected to prevent replay to a fresh target. Drain before rotating the gateway leaf certificate.
- Validate on a staging host. Linux CI runs `WSSMUX_BIN=target/debug/wssmux python3 -B tests/continuity.py` after fixture generation. It kills both independent tunnel pairs during traffic, starts fresh processes, checks byte order and half-close, counts backend accepts and checks rejection after anchor loss. For a local TLS-only test with generated fixtures use `python3 -B tests/continuity.py --direct`. These tests do not establish a production throughput or long-duration stability guarantee.
