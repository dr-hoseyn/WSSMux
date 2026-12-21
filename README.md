# WSSMux

[Persian setup guide](docs/FA.md)

Standalone reverse TCP over authenticated WebSocket, TLS and smux. A single Rust executable runs either endpoint. One client owns each server control generation. There is no Go process, management daemon or runtime dependency on BackPack.

**Validation build.** See the [recovery fixes and checks](docs/RECOVERY.md). Read [current performance and limitations](docs/PERFORMANCE.md) and [initial test evidence](docs/VALIDATION.md) before considering migration. This project is derived from [BackPack](https://github.com/dr-hoseyn/BackPack/tree/76fa9611fe4fedd8b5ce4f5575cb9008f9440ba9/experimental/wssmux) under [AGPLv3](LICENSE). See [audit](docs/AUDIT.md), [compatibility](docs/COMPATIBILITY.md), [failover](docs/FAILOVER.md) and [security](docs/SECURITY.md).

## Linux setup

Install [WSSMux v0.2.0](https://github.com/dr-hoseyn/WSSMux/releases/tag/v0.2.0) from Bash on Linux with systemd (x86_64 or ARM64).

```sh
bash <(curl -fsSL https://raw.githubusercontent.com/dr-hoseyn/WSSMux/main/install.sh)
```

The command downloads and checks the prebuilt binary before calling the installer with `sudo`. Install the same version on both endpoints.

To build from source, use rustup, a C toolchain and the toolchain pinned in rust-toolchain.toml. The runtime needs no OpenSSL command or Python.

```sh
cargo build --locked --release -p wssmux
target/release/wssmux version
sudo sh scripts/install.sh
```

The installer creates the service account and installs the binary, systemd template and missing configuration examples. It does not start a service. To use a supplied Linux executable instead, pass its absolute path to the script. Existing binary and unit are replaced. Preserve a known-good copy for rollback.

1. Choose a DNS identity in the server certificate SAN, such as tunnel.example.org. On the server, install a PEM certificate chain (leaf first) at /etc/wssmux/fullchain.pem and its private key at /etc/wssmux/private.key. On the client, install the issuing CA at /etc/wssmux/ca.pem. Use a securely provisioned CA or a public CA bundle. Never deploy fixtures/pki.
2. Generate one high-entropy token on a trusted host with `(umask 077 && openssl rand -hex 32 > token)`. Transfer the identical file privately to both machines. On each, use `sudo install -o wssmux -g wssmux -m 0400 token /etc/wssmux/token`. Apply the same owner and mode to the server private key. Certificates must be readable by the service. Keep the configuration and trust store under administrator control.
3. Edit [server.toml](configs/server.toml) on the ingress machine and [client.toml](configs/client.toml) near the backend. Replace all example addresses and names. The example listens on TCP 8443 for WSS and exposes TCP 8080 only on server loopback. Traffic exits at client loopback TCP 9000. The backend must already be listening. Only open the intended ports in the host firewall. For IPv6, configure a listener or forwarding path that actually reaches the same server. An IPv4 wildcard alone cannot receive IPv6.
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

The service template sets LimitNOFILE to 262144. On Linux, admission
reserves descriptors for control, carriers and listeners. See
[descriptor limits and diagnostics](docs/DESCRIPTORS.md) before increasing
the user limit.

Unknown keys fail validation. Times are seconds. Server map entries use listener=target. The client must allow the exact target string. A target can be a local port, host:port, [IPv6]:port or up to 32 ordered alternatives joined with |. Only enable proxy on the server when the backend expects PROXY v2.

|Key|Default and meaning|
|---|---|
|role, hub, token_file|Required role, literal IP:port and shared secret file|
|cert, key, map|Required server chain, key and 1 to 256 reverse TCP rules|
|ca, name, allow|Client trust roots, TLS name (defaults to primary IP) and required exact targets|
|leaf_sha256|Optional client leaf DER SHA-256, 64 hex digits, in addition to CA and name|
|tls, version|Strings both / 12 / 13 and auto / 1 / 2|
|sessions, pool, per, limit|4 carriers, floor 1, 4096 streams per carrier on server, 4096 concurrent users. Match limits at both ends.|
|workers, frame, receive, stream|2 Tokio workers, 32768 configured frame, 32 MiB receive, 16 MiB stream windows in bytes|
|dial, half|10 s total dial budget, 300 s inactivity after either half closes. Explicit half=0 disables expiry|
|backend_parallel, backend_rate|Client defaults to 64 concurrent backend setups and 2,048 new targets/s with an initial burst of 32. Set backend_rate=0 to disable pacing|
|receive_total|512 MiB nominal payload credit per process in bytes, divided over sessions plus up to eight retiring carriers|
|primary_first|Client only. False by default. True starts each control reconnect at the configured hub.|
|backups, health|Empty list and false. See [policy](docs/FAILOVER.md).|
|log, status_file|Lifecycle events on by default. Optional private JSON file refreshed each second. Use a separate path per process.|

The backend dial budget includes queueing and pacing. All mappings share these client limits. Size them for the backend accept queues and expected arrival rate. Requests that cannot start within the dial budget fail without replay. Status reports backend_failures, backend_timeouts, backend_refused, dns_failures and relay_failures. Attempt counters can include failed alternatives even when another address succeeds.

The effective receive window is the smaller of receive and receive_total divided by sessions + min(sessions, 8). Allow at least 65,536 bytes per carrier in receive_total. The stream window is limited to the resulting receive window. Check receive_per_carrier, stream_window, buffered_bytes and sampled_peak_bytes in status. Credit excludes allocation overhead, a possible last-frame overshoot, TLS and socket buffers.

After control loss, new users wait for a current carrier. With upgraded peers, active traffic may finish on the previous generation for up to 60 seconds. A further control replacement, data failure or shutdown can shorten that grace. Client handshakes for data are limited to eight at once. Retries use jitter, and rapid disconnects retain backoff. Half-closed occupancy and expiry appear in half_closed and half_expired.

Mapped connections hold an effective user slot until the relay finishes, including while half-closed. At most 128 admitted connections across all mappings can wait for a carrier, within the effective user limit. Route setup has a 12-second deadline, followed by up to 3 seconds for the forwarding prelude. The status snapshot reports capacity refusals in `capacity_rejected` (also `rejected_users`), excess waiters in `queue_full`, and expired waits in `control_timeout` or `data_timeout`. A prelude that may have delivered bytes is never replayed.

For high RTT or packet loss, see the [WAN settings and reproducible comparison](docs/WAN.md). See also [download rates with automatic carrier growth](docs/SPEED.md). The early response window requires smux v2. Auto negotiation still prefers v1.

For small hosts, workers=1 runs the service on one Tokio thread. The two-worker default kept memory and tail latency lower at 10,000 streams in the [worker comparison](docs/PERFORMANCE.md). The default connection limit is 4096. The stress lab sets limit=16384, per=1024 and sessions=16 at both ends.

When status_file is configured, the process keeps one extra file descriptor open for a lock beside the snapshot. Do not remove the .lock file while the service is running. An existing snapshot must belong to WSSMux and match the role. A second process using the same status path fails before it can connect or bind. This does not prevent replacement by a client with a different status path.

The status command reads the last snapshot. Check state, timestamp and PID for staleness. Linux CPU ticks are cumulative user plus system, memory is RSS in KiB. Traffic counts successful relay writes in each direction and excludes framing. Optional GNU build `--features profile-alloc` enables allocation counters. SIGINT and SIGTERM close admissions and allow up to five seconds for draining before cancellation and task cleanup.

Only interval, probe_timeout, improvement and streak can reload via SIGHUP or `systemctl reload wssmux@client`. Check the reload event and reported policy. Changed policy settings interrupt the old probe interval immediately. Unsupported changes reject the whole update. Credential file contents, listener changes, health enablement and all other settings require validated restart. Keep the previous configuration, key pair and binary together for rollback. Restart interrupts streams.

## Development

```sh
sh fixtures/generate.sh
cargo fmt --all -- --check
cargo test --locked --workspace -- --test-threads=1
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo build --locked --release -p wssmux
python3 tests/lab.py
```

Use a dedicated Linux runner. Test certificates are short-lived. The optional [Lab workflow](.github/workflows/lab.yml) fetches only a pinned stock Rust workspace for comparison. [Original benchmark notes](BENCHMARKS.md), patches and CSVs are archived evidence. Paths and Go commands in those notes refer to the upstream lab.
