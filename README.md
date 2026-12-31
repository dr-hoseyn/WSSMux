# WSSMux

[Persian setup guide](docs/FA.md)

[Optional personal Telegram controller](telegram/README.md) · Monitor existing Linux endpoints and manage systemd services from one private group, with an explicit owner ID and optional forum topic.

Standalone reverse TCP over authenticated WebSocket and smux with TLS by default. [Optional WSMux without TLS](docs/WSMUX.md) requires a trusted or separately encrypted path. A single Rust executable runs either endpoint. One client owns each server control generation. There is no Go process, management daemon or runtime dependency on BackPack.

**Validation build.** See the [recovery fixes and checks](docs/RECOVERY.md). Read [current performance and limitations](docs/PERFORMANCE.md) and [initial test evidence](docs/VALIDATION.md) before considering migration. This project is derived from [BackPack](https://github.com/dr-hoseyn/BackPack/tree/76fa9611fe4fedd8b5ce4f5575cb9008f9440ba9/experimental/wssmux) under [AGPLv3](LICENSE). See [audit](docs/AUDIT.md), [compatibility](docs/COMPATIBILITY.md), [failover](docs/FAILOVER.md) and [security](docs/SECURITY.md).

[Striped transfers](docs/STRIPE.md) require compatible versions on both ends. Upgrade both peers together when moving to v0.7.0.

## Quick start

1. [Install WSSMux](#linux-setup) on both hosts. Put the TLS certificate and key on the server, the issuing CA on the client and the same random token on both.
2. Edit the [server](configs/server.toml) and [client](configs/client.toml) templates under `/etc/wssmux`. Set the client's `hub` to the server address and `name` to the certificate's DNS name. For a single backend on the client's loopback port 9000, use `map = ["127.0.0.1:8080=127.0.0.1:9000"]` on the server and `allow = ["127.0.0.1:9000"]` on the client.
3. Run these commands on the server first, then on the client. Set `role` to the local role.

   ```sh
   role=server
   sudo -u wssmux wssmux check --config "/etc/wssmux/$role.toml" &&
     sudo systemctl enable --now "wssmux@$role"
   ```

4. On the client, run `sudo -u wssmux wssmux ready --config /etc/wssmux/client.toml`. From the server, connect to `127.0.0.1:8080` with the backend's usual client and check its response.

### Starting profiles

Edit existing keys in place. Start with one profile on both peers.

| Use case | Both peers | Client only |
|---|---|---|
| Adaptive WAN (WAN 9, default) | Upgrade and restart both peers together. | 24 warm carriers, 26 sessions. |
| Small host, modest load | Set `manual_tuning = true`, `workers = 1`, `sessions = 2` and `limit = 512`. | Set `pool = 1` to keep one carrier warm. |
| Legacy negotiation | Set `manual_tuning = true` on both peers. | Configure individual settings as before. |

**Upgrade:** WSSMux applies the WAN 9 preset when loading existing configurations as well. It replaces older performance settings in memory, including pinned mux versions, pool and session counts, worker counts, striping, congestion policy and replay timing. It does not rewrite files. Use `manual_tuning = true` for the small-host profile or to keep manual settings. Older binaries may reject this new key.

For a single TLS hub, fast WAN clients can prepare a spare connection during bulk transfers. See [standby behavior and socket costs](docs/WAN.md#standby-tls-connections).

The small-host profile caps concurrent users at 512 before descriptor and memory limits. The WAN profile can use more sockets and memory. See [WAN tradeoffs](docs/WAN.md) for sizing and performance considerations.

## Linux setup

For an interactive installer and service menu, run the following from a private directory on Linux with systemd. Run `wssmux` again to manage either role. Repeat the download and install commands to refresh the menu and trusted release checksums.

```sh
curl -fsSL https://raw.githubusercontent.com/dr-hoseyn/WSSMux/main/install.sh -o install.sh &&
sudo install -D -m 0755 install.sh /usr/local/sbin/wssmux &&
export PATH="/usr/local/sbin:$PATH" &&
wssmux
```

Keep `/usr/local/sbin` before `/usr/local/bin` in your shell PATH. The launcher forwards CLI commands to the original binary in `/usr/local/bin`. From a checkout, use `sh install.sh --menu`. Choose **1** to install or update, then **2** (server) or **3** (client). Provision credentials as described below. Edit and check the config before starting. Start and enable at boot are separate actions. Updates leave running processes alone until you restart them.

Each role has service status, tunnel readiness and three journal views. Recent logs shows 100 entries. Live log starts with 200 entries and follows new ones until Ctrl+C. Logs since boot shows up to 200 entries from the current boot. Retention follows the system journal policy.

### Non-interactive installation

Install [the latest published WSSMux release](https://github.com/dr-hoseyn/WSSMux/releases/latest) from Bash on Linux with systemd (x86_64 or ARM64).

```sh
bash <(curl -fsSL https://raw.githubusercontent.com/dr-hoseyn/WSSMux/main/install.sh)
```

Pass a tag as the first argument to select a release. The installer verifies the archive against the SHA-256 digest pinned in the installer for that tag and architecture. Before invoking `sudo`, it checks that `wssmux version` matches the selected tag. Use a current copy of the installer from a trusted checkout. If a tag has no pin, build that tag from source.

Maintainers should dispatch Release packages on the version tag (for example `v0.6.1`). Tests and cargo audit must pass before packaging. The workflow attests each archive, checks both package digests and creates an installer update branch from `main`. Follow the comparison link in the job summary to review and merge the pins before publishing those exact archives. The installer reads its pins from the reviewed source, independently of the release assets.

The command downloads and checks the prebuilt binary before calling the installer with `sudo`. Install the same version on both endpoints.

To build from source, use rustup, a C toolchain and the toolchain pinned in rust-toolchain.toml. The runtime needs no OpenSSL command or Python.

```sh
cargo build --locked --release -p wssmux
target/release/wssmux version
sudo sh scripts/install.sh
```

The installer creates the service account and installs the binary, systemd template and missing configuration examples. It does not start a service. To use a supplied Linux executable instead, pass its absolute path to the script.

The source installer stages the files before replacing the binary and unit. It preserves existing configs. If `server.toml` or `client.toml` already exists, it must be a regular file or a link to one. A directory, broken link or special file stops installation before the binary and unit are replaced.

The Linux installer locks the configuration directory with `flock`, stages hard links on each destination filesystem and uses GNU `sync -f` to persist a recovery record before replacing the binary and unit. If installation is interrupted, rerun the installer with an intact package. It rolls back any pending transaction and reloads systemd before retrying. Keep the staging directories and `/usr/local/bin/wssmux.install-pending` until recovery completes. Check the reported paths if recovery fails. Newly created example configs may remain.

The two paths change separately. GNU `mv --exchange` swaps each existing entry when supported by the installed tools. With older tools the path can briefly be absent during replacement. Rollback uses no-clobber links and preserves concurrent replacements. Coordinate external package writers using the same directory lock. In-place writes can also change hard-link backups. Keep an independent backup for power loss or storage failure.

1. Choose a DNS identity in the server certificate SAN, such as tunnel.example.org. On the server, install a PEM certificate chain (leaf first) at /etc/wssmux/fullchain.pem and its private key at /etc/wssmux/private.key. On the client, install the issuing CA at /etc/wssmux/ca.pem. Use a securely provisioned CA or a public CA bundle. Never deploy material from `fixtures/pki` or `fixtures/lab-pki`.
2. Generate one high-entropy token on a trusted host with `(umask 077 && openssl rand -hex 32 > token)`. Transfer the identical file privately to both machines. On each, use `sudo install -o wssmux -g wssmux -m 0400 token /etc/wssmux/token`. Apply the same owner and mode to the server private key. Certificates must be readable by the service. Keep the configuration and trust store under administrator control.
3. Edit [server.toml](configs/server.toml) on the ingress machine and [client.toml](configs/client.toml) near the backend. Replace all example addresses and names. The example listens on TCP 8443 for WSS and exposes TCP 8080 only on server loopback. The default target is 127.0.0.1:9000 on the client. Verify that this address serves the intended backend before starting either peer. Only open the intended ports in the host firewall. For IPv6, configure a listener or forwarding path that actually reaches the same server. An IPv4 wildcard alone cannot receive IPv6.
4. Start the server first, then the client. On each host set ROLE to the appropriate value.

```sh
ROLE=server
sudo -u wssmux wssmux check --config /etc/wssmux/$ROLE.toml
sudo systemctl enable --now wssmux@$ROLE
sudo -u wssmux wssmux status --config /etc/wssmux/$ROLE.toml
sudo journalctl -u wssmux@$ROLE -n 30
```

On the client, `sudo -u wssmux wssmux probe --config /etc/wssmux/client.toml` tests an authenticated upgrade. Test the actual backend through the server mapping too. For a foreground process, run `wssmux client --config client.toml` or `wssmux server --config server.toml` with writable status directories, or omit status_file. Relative paths resolve from the working directory. Running a second client can displace the first.

## Configuration reference

Save configuration files as UTF-8 TOML. The `--config` argument accepts native filesystem paths. When decoding or parsing fails, the CLI reports the byte offset (starting at 0), line and column (starting at 1) without printing the input. If the parser has no specific location, the diagnostic points to the start of the file.

The service template sets LimitNOFILE to 262144. On Linux, admission
reserves descriptors for control, carriers and listeners. See
[descriptor limits and diagnostics](docs/DESCRIPTORS.md) before increasing
the user limit.

Unknown keys fail validation. Times are seconds. Server map entries use listener=target. The client must allow the exact target string. IPv4-mapped IPv6 destinations use IPv4 sockets after this check. A target can be a local port, host:port, [IPv6]:port or up to 32 ordered alternatives joined with |. Backend host names may contain ASCII letters, digits, dots, hyphens and underscores. The system resolver handles local aliases as well as DNS names. A trailing dot remains part of the exact target. Backend ports must contain only decimal digits and be in the range 1 to 65535. Only enable proxy on the server when the backend expects PROXY v2.

**Optional loopback rotation.** Use `loopback4(PORT)` as the target in both
files to select addresses 127.0.0.1 through 127.0.0.4. An equivalent explicit
list also works.
For each new stream the client rotates the first destination and tries
alternatives on connection failure. Each stream stays on one socket. Using
four destination addresses gives TCP four separate sets of connection tuples,
which can reduce source port contention and kernel CPU on busy Linux clients.

Verify the expected application response at every address. Another service
on the same port at a different loopback address could otherwise receive
traffic. Keep listeners private. If only one address serves the intended
backend, use that exact address and port in both files. A refused connection
can fall back to another address, but an unexpected service that accepts TCP
cannot be detected by the rotation logic.

The installer preserves existing configuration files. To switch an existing
pair to a single backend, enter the same explicit address and port in the
server's map target and the client's allow entry.
Validate both files with `wssmux check --config FILE` and coordinate a restart.
Restore both original files and restart both peers to roll back.

On the client, compare CPU at similar connection rates and check changes in
`backend_failures`. Inspect socket counts with the configured backend port.

```sh
cat /proc/sys/net/ipv4/ip_local_port_range
for ip in 127.0.0.1 127.0.0.2 127.0.0.3 127.0.0.4; do
    printf '%s ' "$ip"
    ss -Htan dst "$ip:9000" | wc -l
done
```

|Key|Default and meaning|
|---|---|
|role, hub, token_file|Required role, literal IP:port and shared secret file|
|metrics_bind|Optional loopback address and port for Prometheus. Disabled by default.|
|protocol|Default `"wssmux"` (TLS). Explicit `"wsmux"` on both peers selects plaintext. No automatic fallback.|
|allow_plaintext_remote|Required on WSMux peers with a non-loopback hub or backup. Default false. Use a trusted or independently encrypted path.|
|cert, key, map|Server chain and key for WSSMux, 1 to 256 reverse TCP rules for both protocols|
|ca, name, allow|Client trust roots, TLS name (defaults to primary IP) and required exact targets|
|leaf_sha256|Optional client leaf DER SHA-256, 64 hex digits, in addition to CA and name|
|tls, version|Strings both / 12 / 13 and auto / 1 / 2|
|manual_tuning|Default false. Set true on both upgraded peers to use the individual tuning options below. See [WAN defaults](docs/WAN.md#fast-wan-defaults).|
|sessions, pool, per, limit|In manual mode, derived at startup from CPU, memory and explicit limits. The client maintains the pool floor.|
|workers, frame, receive, stream|Automatic sizing when omitted, packaged settings below, 32768 configured frame, 32 MiB receive, 16 MiB stream windows in bytes|
|shutdown_drain_seconds|0–300. Time for admitted connections to finish after SIGINT or SIGTERM, default 5. Zero proceeds directly to task cleanup. See planned maintenance below.|
|drain_seconds|0–86400. Default 0. Zero on both peers disables timed retirement.|
|drain_idle_seconds|0–86400. With drain_seconds=0, retire a carrier after an inactive sampling interval (default 300 seconds). Zero disables idle expiry.|
|queue_limit, queue_per_map|Server only. Shared waiting limit 1–65536 (default 2048). Per-listener default is half the queue, rounded up, when multiple mappings are configured, or the full queue for a single mapping.|
|map_sources, allow_unrestricted_maps|Server only. Non-loopback mapped listeners require a list of permitted source IP addresses or explicit opt-in with `allow_unrestricted_maps = true`. The allowlist applies to every mapped listener.|
|revoke_on_token_reload|Server only, Unix reload. Changing the token ends existing control and data sessions by default. Set to false before starting the server to preserve sessions during planned rotation.|
|route_timeout|Server only. Route setup budget in seconds, 1–300, default 12.|
|stripe_upload|On with WAN 9. Off in manual mode by default. Enable on both peers with stripe and v2 for bidirectional pairing.|
|stripe_first|On an adaptive v2 server, allow an initial pairing trial per source IP and mapping. Defaults to on with lossy_wan and adaptive striping, otherwise off.|
|probe_payload|Enabled on both peers by default. Health monitoring samples 16 KiB initially and every 3 rounds for multi-address WSMux or 12 rounds otherwise. Impairment can trigger extra samples. See [probe costs](docs/FAILOVER.md).|
|carrier_congestion|Local data sockets on either peer. WAN 9 selects BBR when available. Manual `auto` retains conditional Linux BBR. Use `system` to inherit the OS policy or explicitly request `bbr` or `cubic` on Linux. See [carrier congestion control](docs/WAN.md#carrier-congestion-control).|
|resume_record_bytes|Maximum outbound replay payload, 16384–65504 bytes. In manual mode the default is 65504, or 16400 with lossy_wan unless adaptive BBR is used. Automatic WSMux sends up to 65504 ready bytes on an uncongested path. See `clean_record_bytes` in status.|
|resume_read_timeout|Read progress timeout in seconds, 5–20. WAN 9 uses 7. Manual mode uses 5 or 15 with lossy_wan.|
|lossy_wan|Enabled with WAN 9. Optional in manual mode. See [WAN tradeoffs](docs/WAN.md).|
|dial, half|10 s total dial budget, 300 s inactivity after either half closes. Explicit half=0 disables expiry|
|backend_parallel, backend_rate|Defaults per base worker (up to four workers) are 64 concurrent setups and 2,048 TCP attempts/s. Explicit limits are process-wide. The shared rate covers address retries and dual-stack fallback with an initial burst of 32. Set backend_rate=0 to disable pacing|
|receive_total|Nominal payload credit in bytes per process. Automatic sizing ranges from 512 MiB to 2 GiB. An explicit byte count takes priority.|
|primary_first|Client only. False by default. True starts each control reconnect at the configured hub.|
|spread_routes|Client only, off by default. Rotate new data carriers across reachable addresses of the same server. Start with pool=2 and sessions=2 for two routes.|
|control_resume|Enable on both WSS peers to reattach a failed control socket to its existing generation. Defaults to the value of `lossy_wan` (otherwise false). Requires authenticated TLS.|
|control_silence|7–12 seconds, default 12. Local receive deadline for negotiated 3-second control heartbeats. Shorter deadlines increase false reconnects under jitter.|
|probe_timeout|1–60 seconds, default 3. Independent budget for each background health check, including TCP, TLS, upgrade and optional payload.|
|backups, health|Empty backup list. Client health monitoring is enabled by default. See [policy](docs/FAILOVER.md).|
|log, status_file|Lifecycle events on by default. Optional private JSON file refreshed each second. Use a separate path per process.|

The backend dial budget includes queueing and pacing. Each TCP handshake gets at most three seconds after pacing, within the remaining address budget. The client shares the global concurrency and pacing limits across all targets. With at least two global slots, each allowed target group can hold a half, a third or a quarter of the global slots (rounded up), depending on whether there are two, three or four or more distinct groups. A single group can use the whole pool. Waiting for a group slot does not hold a global slot. Size the limits for the backend accept queues and expected arrival rate. Requests that cannot start within the dial budget fail without replay. Status reports backend_failures, backend_timeouts, backend_refused, dns_failures and relay_failures. Attempt counters can include failed alternatives even when another address succeeds.

Hostname backends use the operating system resolver with up to 16 concurrent lookups, capped by `backend_parallel`. Overlapping requests for the same hostname and port share a lookup until its original budget expires. Each caller keeps its own deadline. The application does not cache finished results. Waiting for a resolver slot counts against the dial budget. A running system lookup can outlive that budget. Status reporting and service shutdown proceed independently.

With `receive_total` omitted, each endpoint targets 4 MiB per planned session at startup. The automatic budget takes the smaller of this target and one third of the detected memory limit, then clamps the result to 512 MiB through 2 GiB. If memory detection fails it stays at 512 MiB. The limit uses host memory and any detected cgroup v2 ceiling. This is a per-process budget. Set an explicit value when sharing a host across many processes.

For example, with `sessions = 512` and at least 6 GiB of detected memory, 2 GiB divided among 520 slots allows 4,129,776 bytes per carrier. To pin that same budget on both endpoints, set `receive_total = 2147483648` on each. To retain the earlier budget, set `receive_total = 536870912`. Check `receive_total` and `receive_total_auto` in status after restart. Increasing credit can raise peak memory use when many streams stall.

The effective receive window is the smaller of receive and receive_total divided by sessions + min(2 * sessions, 8). Allow at least 65,536 bytes per carrier in receive_total. The stream window is limited to the resulting receive window. Check receive_per_carrier, stream_window, buffered_bytes and sampled_peak_bytes in status. Credit excludes allocation overhead, a possible last-frame overshoot, TLS and socket buffers.

**Automatic connection recovery.** Two upgraded peers using either WSSMux or WSMux keep smux v1 or v2 streams alive across a broken data socket. The recovery window after detection is 90 seconds with WSMux WAN mode on both peers and 30 seconds otherwise. The client must reconnect to the same running server. Existing TCP endpoints stay open and only missing mux bytes are retransmitted. Older peers continue to use the original transport. See [recovery limits, memory and counters](docs/RESUME.md).

With negotiated `control_resume`, a transport error allows the client up to 3.5 seconds (capped by dial) to reconnect using a server-issued ticket. The client prioritizes routes from its latest health round, breaking equal scores by the most recent control address. The first pair shares up to half the window when other routes remain, or the whole window when there are only two routes. The server waits up to four seconds and can keep assigning healthy carriers. The ticket is scoped to the current process and generation. Replacement requires normal authentication and matching capacity. WSMux, older peers, graceful shutdown and failed recovery use the usual retirement path.

After generation retirement, new users wait for a current carrier. With both peers upgraded, established streams can finish on healthy carriers across repeated control losses. With a positive setting each generation gets up to `drain_seconds` from its own control loss. Reconnecting does not reset that timer. Use the default `drain_seconds = 0` on both peers to let active streams finish without this timer. The retiring carrier samples aggregate payload progress every `drain_idle_seconds` (default 300). An entire sample interval without progress ends that carrier. An interval that includes data socket recovery does not count as idle. Activity on one stream keeps its siblings alive. Payload progress on either lane of a striped relay keeps both carriers active. Setting both values to zero allows indefinite retention. Restarting either process still interrupts streams. Idle carriers leave early. Shutdown or an unrecoverable data failure can end streams sooner.

Each peer limits all data carriers together to `sessions + min(2 * sessions, 8)`. Up to eight extra slots cover retiring carriers. When every slot is busy, refill waits for a slot to return. Existing carriers keep their streams. New requests can hit the queue limit or route timeout during this wait. Keep a finite drain deadline when admission latency matters. Upgrade both peers together and check receive_total and descriptor headroom for the larger overlap on small pools. Status reports `current_carriers`, `retiring_carriers`, `retiring_generations`, `carrier_slots_used`, `carrier_slots_peak`, `carrier_limit`, `pressure_retirements` (retained for compatibility, now zero) and `runtime_tasks`.

Upgrade both peers before relying on preservation. In either mixed direction with v0.2.0, control reconnects and fresh traffic works, but existing streams may close on the first loss. Mixed versions retain the legacy data framing. See [the compatibility tests](docs/STAGE1_TEST_RESULTS.md#stage-12-multi-generation-retirement).

Client handshakes for data are limited to eight at once, with at most seven fresh setups to preserve room for resume. Retries use jitter, and rapid disconnects retain backoff. Half-closed occupancy and expiry appear in half_closed and half_expired.

The hub allows five seconds for TLS and upgrade. Public handshakes share a descriptor budget with up to eight slots set aside for the last 64 authenticated IPs. New connections always need the token. Public slots are limited per IPv4 address or IPv6 /64 to half the public pool (minimum one, maximum 16). The reserve matches exact IPs and starts empty after restart. Shared NATs and proxies share limits. If peer addresses are fixed, restrict hub ingress to them.

A second authenticated control receives a refusal (`control_already_active`) while the owner responds. After 4.5 seconds of silence (15 for legacy peers), a new authenticated control can take over. A slow or lossy path may trigger takeover if a competing client connects.

Before upgrading an existing non-loopback `map`, add `map_sources = ["192.0.2.10", "2001:db8::10"]` with the actual connecting addresses, or set `allow_unrestricted_maps = true` when access is managed outside WSSMux or intended to be public. The allowlist compares the TCP peer address, including when a proxy connects on a user's behalf. Loopback-only deployments need no change.

Set positive `users_per_ip` and `users_per_map` on the server to cap queued and active users per source and per mapping. The source limit counts each IPv4 address or IPv6 /64 as one source and shares counts across the listeners where it applies. It defaults to half the local effective user limit on non-loopback mappings. Loopback source limits are opt-in. With an explicit `map_sources` list, server `ready` reports a mapping as blocked if no permitted source matches its address family or all matching sources have reached their limit. A dual-stack IPv6 wildcard listener can use either family. The per-mapping cap defaults to half the local effective user limit when there are multiple mappings. These defaults round up. An explicit setting can restore the full local share. Linux requests TCP keepalive on user and backend sockets after 60 idle seconds with three probes spaced ten seconds apart. A paused reader keeps its connection while the carrier has room. Every five seconds, a stalled writer holding queued data on a blocked carrier can be reset to release shared capacity.

The per-mapping caps keep one busy listener from taking the full local budget. With four mappings, two busy listeners can still take all available slots. The limits do not reserve capacity for each mapping. A proxy or NAT that presents one source address shares that address's limit across its users and non-loopback mappings. For example, a single proxy can consume at most 5,000 of 10,000 local slots by default. Set an explicit `users_per_ip` appropriate for the aggregate traffic if that proxy needs more capacity.

Mapped connections hold an effective user slot until the relay finishes, including while half-closed. By default up to 2048 admitted connections across all mappings can wait for a carrier, within the effective user limit. For example, `queue_limit = 512` and `queue_per_map = 256` prevent one mapping from filling the shared wait queue. The user budget still applies across all mappings. Queued carrier assignments are served in arrival order across listeners. Route setup has a configurable 12-second default deadline measured from TCP acceptance, including worker dispatch, followed by `prelude_timeout` for the forwarding prelude (1–300 seconds, default 30 on each peer). On the client the prelude budget starts when a stream is admitted. Paired streams share the earlier of their two deadlines, regardless of which header arrives first. The status snapshot reports capacity refusals in `capacity_rejected`, source allowlist denials in `map_source_rejected`, their sum in `rejected_users`, excess waiters in `queue_full`, and expired waits in `control_timeout` or `data_timeout`. While waiting for assignment, a TCP reset releases both queue reservations on the next check (every 200 ms) and increments `queue_abandoned`. A write half-close keeps its place. A prelude that may have delivered bytes is never replayed.

For high RTT or packet loss, see the [WAN settings and reproducible comparison](docs/WAN.md). See also [download rates with automatic carrier growth](docs/SPEED.md). The early response window requires smux v2. For new authenticated, resumable data links between updated peers, auto mode prefers v2 so each stream has independent flow control. Earlier WSSMux auto peers retain v1. In manual mode explicit version settings still win and reconnects keep the negotiated version. Upgrade both ends for the new automatic preference.

### Automatic sizing

Both endpoints size themselves on startup. Omit `workers`, `sessions`, `pool`, `per` and `limit` to use the defaults. Each explicit integer overrides its own setting. Restart after changing resource limits. A previously omitted value now follows the new defaults. To reproduce the old fixed defaults set workers=2, sessions=4, pool=1, per=4096 and limit=4096.

* Omitting `workers` or setting `workers = "auto"` selects a live range at startup. See the table below. CPU detection falls back to one worker. Explicit counts from 1 to 128 take precedence.
* The automatic user target is the smaller of 8192 per worker (up to 32768) and one third of detected RAM divided by 128 KiB. Linux uses the lower of host RAM and visible cgroup v2 memory limits. Unknown memory gives a 4096-user target. This is a planning estimate. Actual memory depends on traffic, socket queues and receive windows. The descriptor budget further limits admissions.
* With at least eight available CPUs and six workers, the session ceiling targets 512 users per carrier. Otherwise it targets 1024. Explicit `per` takes precedence. The client starts up to two warm carriers per worker, capped at eight by default. Automatic sizing on these larger hosts retains room for up to 1024 users per session in case the peer negotiates fewer sessions. The total user limit still applies. A fixed session count and fixed `per` bound the automatic user target.
* A server with automatic or fixed limits exchanges capacity on authenticated control setup with compatible clients. Each side honors the smaller session and user ceilings. The server also enforces its per-carrier cap. Older peers use local settings. Check `agreed_sessions` and `agreed_limit` in status alongside local settings, `effective_limit` and live `carriers`.
* With automatic sessions and at least eight available CPUs and four workers, the server requests extra carriers above 32 users per carrier. Other automatically sized servers use 128. With a fixed session ceiling above the configured floor and `per` greater than one, the target is 64. All thresholds are capped at half the per-carrier limit, rounded down with a minimum of one. Recovering connections are discounted by up to half of the eligible pool when estimating demand. Status reports this threshold as `growth_target`. It bounds background requests to four outstanding and retires unused surplus carriers after at least 60 seconds. Active streams stay on their original carrier.

For example, with `sessions = 512`, `per = 512` and 128 healthy warm carriers, proactive growth starts on the 8193rd concurrent assignment. A floor of 256 moves that threshold to 16385. Smaller workloads can measure transfer speed, but cannot demonstrate this growth by themselves.

On v2 carriers above 25% receive occupancy, new credit is limited to a share of 75% of the bucket per open stream, subject to initial credit and previously authorized bytes. A blocked TCP sink under persistent carrier pressure may be dropped after 15 seconds of cumulative write time below 1 KiB/s. If a WSS carrier with negotiated stream reset spends 15 seconds unable to read the next data frame because the receive bucket is full, it resets the stream with the largest unread queue to free space. Four seconds without download progress at the TCP sink clears the placement penalty. Both stripe modes avoid pairing known download rates at least 2:1 apart. An established pair still uses ordered 64 KiB runs.

The short-packet scheduler alternates control or data up to 16 KiB with bulk turns when both queues have work. A competing ready stream limits new bulk admissions to 32 KiB. Existing batches remain ordered. In the general profile, a stalled carrier can trigger a shared wait of up to 250 ms for a spare, capped at half the remaining routing budget. With `lossy_wan`, spare requests usually run in the background. A small, simultaneous burst on a single slow-to-establish carrier can briefly wait for independent carriers while later arrivals use the original carrier. Small pools can grow toward eight during a burst, within negotiated limits.

Every five seconds the server compares carriers with active bulk downloads. Three consecutive samples below one quarter of the fastest busy carrier (at least 64 KiB/s) lower assignment priority and request a replacement if capacity permits. Healthy carriers take precedence. Existing streams stay attached and an idle slow carrier above the warm floor can retire early.

Linux data carriers request a 128 KiB TCP_NOTSENT_LOWAT when the system threshold is larger. The status field `carrier_congestion` counts live carriers by the algorithm observed at setup or replacement. Unavailable observations use `unknown`. Check this field when using automatic BBR selection.

After two consecutive credit updates below 25% free space, v2 receivers withhold new credit down to the larger of 256 KiB and one quarter of the bucket. Existing grants remain valid. A trickling writer holding up reception can be disconnected after 15 seconds of observed pressure with less than 4 KiB of progress.

For smux v2, large reads can increase the advertised window beyond half of the receive bucket when enough space remains. The upper bound for large buckets is the smaller of the configured stream limit and three quarters of the bucket. Windows of at least 1 MiB return credit every quarter window. This does not raise `receive_total` or change the wire format.

#### Live relay workers

Fresh installations use `workers = "auto"` on both endpoints. With enough memory, the following ranges apply.

| Available CPUs | Server (ingress) | Client (egress) |
| ---: | ---: | ---: |
| 1 | 1 | 1 |
| 2 | 2 | 2 |
| 3 | 2-3 | 2-3 |
| 4 | 3-4 | 3-4 |
| 5 | 4-5 | 4-5 |
| 6 | 4-6 | 4-6 |
| 7 | 4-6 | 5-7 |
| 8 or more | 4-6 | 6-8 |

The automatic ceiling uses the smallest of available parallelism, the role cap and one worker per 512 MiB of detected total memory, with a minimum of one. Linux includes cgroup v2 memory limits. If memory detection fails, only CPU and role apply. This is a sizing heuristic and does not allocate memory. The base is two thirds of the ceiling rounded up, except that a ceiling of two starts at one if detected memory is below 2 GiB or unknown.

The installer preserves existing TOML files. To use the new defaults on upgrade, remove both numeric worker settings and restart the service. Previously omitted or automatic worker counts now use these role-specific ranges. A numeric `max_workers` overrides the automatic ceiling and can cap the starting count. A numeric `workers` without a ceiling keeps the count fixed.

Set a floor and a ceiling independently on each endpoint. For example, to start with four runtime workers and allow two additional relay threads, use these top-level TOML keys.

```toml
workers = 4
max_workers = 6
```

Equal bounds disable sampling. The ceiling must be between the resolved startup worker count and 128. Choose it to leave CPU for other services. Changing the bounds requires starting the process with the new configuration.

Growth pauses during maintenance, admission pauses or exhaustion of user slots or Linux memory/file descriptor credits. A blocked sample resets the growth streak. When reducing capacity, the controller first retires the extra worker with the fewest tasks. With logging enabled, `relay_workers_changed` records each transition.

Every five seconds the controller measures average Tokio busy time across workers accepting new work. Six consecutive samples at or above 85% add one worker. Thirty consecutive samples at or below 35% retire one. This measures scheduler activity. Linux also checks host CPU as described below. Carrier, session and admission limits stay fixed during scaling.

Listeners and carrier drivers stay on the original runtime. New user relay tasks rotate across the base runtime and additional single-thread runtimes. Existing tasks keep their runtime and sockets. A retiring worker stops accepting tasks and exits after its last task finishes, which can take indefinitely. A rise in demand reuses a draining worker before creating another. The status snapshot reports the `base_workers` floor, `workers` accepting work, additional `draining_workers` and the configured `max_workers`. Adding workers cannot speed up an existing single stream.

#### Growth safeguards

On Linux the host CPU cutoff rises linearly from 80% at 85% relay utilization to 94% at full relay utilization. Each percentage point of steal lowers the cutoff by two points. Steal at or above 5% always blocks growth. Each of the six hot samples must pass its own cutoff. For example, 100% relay utilization with 2% steal permits growth below 90% host CPU. Status exposes `host_limit_percent` and `relay_busy_percent` in `worker_guard`. The controller uses aggregate `/proc/stat` deltas, excluding idle, I/O wait and steal from busy time. These values include other processes and may reflect the entire host in containers. Missing or reset host counters block growth until valid samples return. Other platforms retain the scheduler and admission checks.

After adding a worker, Linux compares process CPU ticks per MiB of relayed payload with the preceding six hot samples. It skips five seconds, then measures two consecutive 15-second windows. Both must show a cost increase above 15% at throughput within 20% of baseline to roll back. Each window and baseline require at least 1 MiB and ten CPU ticks. A rollback stops assigning new relays to the last worker added and lets existing tasks finish. No application restart is involved.

After a change the controller waits at least 60 seconds before growing again, or 180 seconds after rollback. Normal low-load retirement continues. The status field `worker_guard` includes host activity, steal, remaining cooldown samples, trial state and the last comparable cost ratio. It is null before sampling or with a fixed worker count. The ratio compares CPU costs, so 1.2 means 20% more CPU per MiB. Changes in traffic mix may affect this estimate.

When status_file is configured, the process keeps one extra file descriptor open for a lock beside the snapshot. An existing `.lock` must be a regular file. The `check` command validates its type without creating or acquiring the lock. Do not remove it while the service is running. An existing snapshot must belong to WSSMux and match the role. A second process using the same status path fails before it can connect or bind. This does not prevent replacement by a client with a different status path.

Runtime snapshots run on the blocking pool with one write in flight. Shutdown waits for that write before publishing stopped. The connection_errors counter covers errors returned by server connection tasks and client backend tasks. With logging enabled, the first failure and subsequent powers of two for each stage and reason produce a structured log. Reasons are fixed categories such as `auth_failed`, `handshake_failed`, `target_not_allowed`, `dns`, `refused`, and `timeout`. Forwarding failures distinguish negotiated capacity exhaustion (`capacity`) from `mapping_queue_full`, `control_queue_full` and `data_queue_full`. A generic HTTP rejection is logged as a handshake failure on the client. The authenticating server can identify rejected credentials. Client route_failure events follow the same sampling rule separately for each address, stage and reason. The count field tracks all failures for that address and reason_count tracks the matching stage and reason.

The status command reads the last regular snapshot (up to 1 MiB) and checks its role. Use `wssmux ready --config FILE` to require a running snapshot at most five seconds old, a control peer and a current carrier. Both roles reject paused admission and maintenance. On Linux both readiness commands and verified reload require a live PID and matching process_start_ticks. Older snapshots without this field remain readable with status. Start the updated service to publish a verifiable snapshot. On Windows the service holds the stable .lock file and a temporary .PID.INSTANCE.owner file next to the snapshot. Both readiness commands check the instance lock, which Windows releases on exit. Restart older Windows services with the updated binary before using these probes. During control setup, updated peers compare normalized server map targets with the client allow list. Both roles report a mismatch in `ready`, and the server lists the affected listeners. Compatible mappings continue forwarding. With older peers this comparison is unavailable. Client `ready` opens and immediately closes a TCP connection to each mapped backend group, or to each distinct allow group with an older server. It checks up to 16 groups concurrently, using ordered alternatives and a separate budget of min(dial, 3) seconds per group, and reports failed groups and reasons. This can create backend logs. Use `tunnel-ready` for passive checks. Both roles compare the parsed configuration and reloadable policy to the running snapshot and reject exhausted user or assignment limits. The server can only account for a remote limit if it was negotiated. The comparison excludes secret file contents. Client `ready` also rereads the configuration after probing and fails if parsed settings changed during the check. Status updates are sampled, so readiness cannot reserve the next slot. Client readiness uses an independent probe rate of 2048 starts/s. Server readiness covers local admission, including available lanes on current data carriers, the assignment queue and each mapping's admission and queue limits. Use `tunnel-ready` for connectivity during configuration changes or saturation. Verify application responses separately. Server `assignment_limit` is the negotiated or local user ceiling capped by session count times per. Paired transfers can take two assignments. Server `live_lanes` includes assignments still draining across control generations. Both readiness and new assignments check this count against the negotiated client limit. Client `route_load` counts connected carriers and streams by address, including retiring carriers. Check state, timestamp and PID for staleness. Linux CPU ticks are cumulative user plus system, memory is RSS in KiB. Traffic counts successful relay writes in each direction and excludes framing. Optional GNU build `--features profile-alloc` enables allocation counters. SIGINT and SIGTERM close admissions and allow admitted connections up to `shutdown_drain_seconds` to finish before cancellation and task cleanup.

For end-to-end monitoring, send an application request through each mapped
server listener that needs monitoring. Check the expected response within an
explicit timeout. For example, if the default mapping forwards an HTTP health
endpoint that returns a body of `ok`:

```sh
test "$(curl --noproxy '*' -fsS --max-time 5 http://127.0.0.1:8080/healthz)" = ok
```

The TLS server chain and client CA bundle must resolve to regular files of
at most 1 MiB. Symlinks to regular files are supported for renewal.

For a TLS server, check, startup and reload validate the time bounds of the first certificate in the configured chain against the host clock. Expired and future-dated leaves fail validation. A rejected reload preserves the active credentials and reports the event reason `certificate_validity_failed`. A warning appears when the leaf expires within 30 days. Monitor `tls_leaf_seconds_remaining` and `tls_leaf_days_remaining` in the status snapshot for the loaded leaf. Negative values indicate expiration. The renewal hook should reload after installing both files. Clients still verify the chain and hostname at handshake time.

On Unix, TLS servers also check the certificate and key file metadata every 30 seconds. When either changes, the normal reload validation runs and replaces only the TLS credentials. Token and policy changes still require explicit reload. Failed validation keeps the active credentials and retries on subsequent checks. Automatic attempts log a certificate_reload event separately from the verified SIGHUP counters. If a metadata check fails, the event reports certificate_metadata_failed or private_key_read_failed. The server keeps serving with the active credentials and checks again after 30 seconds. Install the matching certificate and key at the configured paths before renewal. The token, certificate, key and CA file contents plus interval, probe_timeout, improvement and streak can reload via SIGHUP or `systemctl reload wssmux@client`. With a status file the updated systemd unit waits up to six seconds for a matching reload_ack ID. The command creates a temporary private .reload file next to the snapshot. After an interrupted command, remove a leftover marker only after confirming no reload command is running. If /bin/kill is missing, the reload command uses the kill command in /bin/sh. An error from an existing kill command stops the reload without a second attempt. Check `reload_ok`, `reload_rejected`, the reported policy and the reload event reason. A reload that needs a restart is reported as `restart_required`. Without a status file verified reload fails before signaling. Direct SIGHUP remains available without confirmation. Install the binary and unit together and run `systemctl daemon-reload`. Changed policy settings interrupt the old probe interval immediately. Unsupported changes reject the whole update. Replace files atomically at the same paths and reload both peers together. A server token change revokes old handshakes, control channels and carriers by default, closing active TCP streams. The listeners stay up and the client reconnects after loading the new token. Certificate-only rotation preserves live sessions. Set `revoke_on_token_reload = false` before starting the server only when a planned rotation needs to preserve existing streams. Invalid files reject the reload. An existing leaf pin may be replaced during rotation. Adding or removing pinning, path changes, listener changes, health enablement and all other settings require validated restart. Keep the previous configuration, key pair and binary together for rollback. Restart interrupts streams.

Run the isolated GitHub Actions rotation test with 10,000 to 25,000 concurrent connections. By default it uses the Linux release allocator. The `rotation-resources` artifact records each peer's open descriptors and RSS at idle, under load, after revocation and after reconnecting. Pass `-f rotation_build=gnu-heap` for a diagnostic build that also reports live heap bytes from each peer's status snapshot.

```sh
gh workflow run lab.yml -f rotation_users=10000
gh run list --workflow lab.yml --limit 5
gh run download RUN_ID -n rotation-resources
```

## Planned maintenance on Linux

Set `shutdown_drain_seconds` on either peer to give admitted connections time to finish during a planned stop or restart. The process exits as soon as its admitted connections finish or the deadline expires. The packaged systemd unit allows 315 seconds for the maximum drain and cleanup. For a custom unit, set `TimeoutStopSec` to at least the configured drain time plus 15 seconds. Connections still open at the deadline close when the process exits. A crash or failover to a different process loses those TCP sockets.

Use this procedure with an updated running process and a configured status file. First confirm its fresh running snapshot contains `maintenance` and matches the systemd MainPID. Sending USR1 or USR2 to older builds can terminate them.

1. Redirect new traffic upstream if continuity for new requests is required. Send `sudo systemctl kill -s USR1 wssmux@server` to pause new user admissions on the ingress. Existing relays and tunnel recovery continue. The same signals work on the client if it needs to drain separately.
2. Read `sudo -u wssmux wssmux status --config /etc/wssmux/server.toml` and wait for a fresh snapshot of the same PID with `maintenance` and `drained` both true. Check `connections` and `maintenance_rejected`. The ready command fails during maintenance. A long-lived user can delay maintenance indefinitely.
3. Restart the intended service only after draining. To cancel or reopen a paused service that was left running, send `sudo systemctl kill -s USR2 wssmux@server`. Wait for readiness and verify a real backend response. New processes start with admissions enabled.

Normal termination still allows five seconds. This procedure lets active connections finish before shutdown. A crash, forced restart or transport failure can still interrupt TCP.

## Prometheus

The exporter includes `wssmux_resource_remaining` and separate counters for backend timeouts in the queue, pacing, DNS and TCP connection stages (`wssmux_backend_{queue,pacing,dns,connect}_timeouts_total`). A single request may try multiple addresses.

Set `metrics_bind = "127.0.0.1:9108"` in either role's TOML file and restart that service. Use distinct ports for services on the same host. A client rejects a metrics address that matches its primary hub, any backup or any literal backend in `allow`, including IPv4-mapped IPv6 aliases, port shortcuts and expanded `loopback4` groups. For hostnames, both forwarding and `ready` exclude DNS answers that point to the client's metrics listener before selecting up to eight distinct addresses. Other addresses and fallback targets remain eligible.

The endpoint accepts `GET /metrics` over plain HTTP on loopback only. It works without `status_file` and uses the same periodic snapshot when both are enabled.

```sh
curl -fsS http://127.0.0.1:9108/metrics
```

For a Prometheus process on the same host, add this job under `scrape_configs`.

```yaml
- job_name: wssmux
  static_configs:
    - targets: ["127.0.0.1:9108"]
```

Each sample has a `role` label. Use `wssmux_connections` and `wssmux_current_carriers` for current load, `rate(wssmux_sent_bytes_total[5m])` for bytes per second and `time() - wssmux_snapshot_timestamp_seconds` for sample age. Counters reset on process restart. Unavailable platform measurements are omitted. The file descriptor and memory admission gauges and rejection counters require the Linux resource monitor. The memory pressure gauge also requires an available memory sample. The endpoint exports numeric values only and limits concurrent requests to eight, with a two-second deadline and a 4 KiB header limit.

## Development

The Rust checks use the public test fixtures checked into `fixtures/pki`. Run them directly from a fresh clone.

```sh
cargo fmt --all -- --check
cargo test --locked --workspace -- --test-threads=1
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo build --locked --release -p wssmux
```

Generate short-lived certificates before running the Python integration tests on Linux.

```sh
sh fixtures/generate.sh
python3 tests/lab.py
```

Use a dedicated Linux runner for the integration tests. The optional [Lab workflow](.github/workflows/lab.yml) fetches only a pinned stock Rust workspace for comparison. [Original benchmark notes](BENCHMARKS.md), patches and CSVs are archived evidence. Paths and Go commands in those notes refer to the upstream lab.
