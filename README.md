# WSSMux

[Persian setup guide](docs/FA.md)

Standalone reverse TCP over authenticated WebSocket, TLS and smux. A single Rust executable runs either endpoint. One client owns each server control generation. There is no Go process, management daemon or runtime dependency on BackPack.

**Validation build.** See the [recovery fixes and checks](docs/RECOVERY.md). Read [current performance and limitations](docs/PERFORMANCE.md) and [initial test evidence](docs/VALIDATION.md) before considering migration. This project is derived from [BackPack](https://github.com/dr-hoseyn/BackPack/tree/76fa9611fe4fedd8b5ce4f5575cb9008f9440ba9/experimental/wssmux) under [AGPLv3](LICENSE). See [audit](docs/AUDIT.md), [compatibility](docs/COMPATIBILITY.md), [failover](docs/FAILOVER.md) and [security](docs/SECURITY.md).

## Linux setup

This branch builds **0.1.1-rc.2** for staging. The upstream download script defaults to [0.1.0](https://github.com/dr-hoseyn/WSSMux/releases/tag/v0.1.0) and will not install these changes. Install matching builds on both endpoints. For a local Linux package, match the archive to the architecture reported by `uname -m` (`x86_64` or `aarch64`). Verify the checksum against the supplied manifest and extract it to a new directory. Check `./wssmux version` and the source commit in `REVISION` before running `sudo sh scripts/install.sh ./wssmux` there. A checksum delivered with the archive is not a publisher signature.

To build from source, use rustup, a C toolchain and the toolchain pinned in rust-toolchain.toml. The runtime needs no OpenSSL command or Python.

```sh
cargo build --locked --release -p wssmux
target/release/wssmux version
sudo sh scripts/install.sh
```

To prepare local release archives, run `python3 -B tests/package.py` in a Git checkout. Build and test the static musl executable from the same clean revision, then run `python3 scripts/package.py x86_64 target/x86_64-unknown-linux-musl/release/wssmux dist` (substitute `aarch64` for ARM64). Use a fresh directory per revision and package architectures sequentially. The script checks ELF layout and package consistency. It cannot prove which sources produced a supplied executable. Verify all manifests after any interruption because the individual files are replaced separately.

The installer creates the service account and installs the binary, systemd template and missing configuration examples. It does not start a service. To use a supplied Linux executable instead, pass its absolute path to the script. The installer requires Linux `flock` and filesystems supporting hard links. It takes an exclusive lock on the config directory during replacement and keeps the previous executable and unit until `systemctl daemon-reload` succeeds. If replacement or reload fails, it attempts to restore both paths, then retries any failed reload. A failed first install can leave the service account, directories and missing configuration examples in place. A failed restore reports the location of the recovery directory.

Keep an independent backup. These renames are separate and rollback cannot run after power loss or SIGKILL. On failure check both paths, verify the installed version and unit, then run `sudo systemctl daemon-reload` before restarting. A successful reload alone does not verify that a service will start.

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
|dial, half|10 total dial budget, 0 disables the half-close idle limit|
|backups, health|Empty list and false. See [policy](docs/FAILOVER.md).|
|log, status_file|Lifecycle events on by default. Optional private JSON file refreshed each second. Use a separate path per process.|

For small hosts, workers=1 runs the service on one Tokio thread. The two-worker default kept memory and tail latency lower at 10,000 streams in the [worker comparison](docs/PERFORMANCE.md). The default connection limit is 4096. The stress lab sets limit=16384, per=1024 and sessions=16 at both ends.

With `status_file` enabled, rc.2 holds two extra file descriptors during normal operation. The `.lock` file prevents competing writers from taking ownership. The `.ready` file is locked only after the current process has written a running snapshot. Publication errors release the latter lock until a successful update, so a stale report cannot signal readiness during a restart or write failure. Keep both files in the private status directory and do not remove them while running. Run the same CLI version as the service. An rc.2 readiness check against an rc.1 process will fail. An existing snapshot must belong to WSSMux and match the role. A second process using the same status path fails before it can connect or bind. This does not prevent replacement by a client with a different status path.

For monitoring, build this branch from source and run `wssmux ready --config /etc/wssmux/client.toml` as the service user on each host with the corresponding role file. Exit zero requires a matching snapshot at most five seconds old, both publisher locks, running state, a control peer and at least one data carrier. The check uses local observations and can lag a disconnect. Monitor the backend through a separate application request. During graceful shutdown the service publishes `draining` before `stopped`. The server refuses new probes and control replacements while admitted streams drain.

Keep the snapshot and lock in a private local directory. Configuration, status, token and key files are limited to 1 MiB each. Certificate and CA files are limited to 16 MiB each. On Unix set the key and token mode to exactly 0400 or 0600. The configuration check rejects wildcard listeners sharing a port with another listener in the same address family.

The status command reads the last snapshot. Check state, timestamp and PID for staleness. Linux CPU ticks are cumulative user plus system, memory is RSS in KiB. Traffic counts successful relay writes in each direction and excludes framing. Optional GNU build `--features profile-alloc` enables allocation counters. SIGINT and SIGTERM close admissions and allow up to five seconds for draining before cancellation and task cleanup.

Use deltas of the cumulative counters between snapshots of the same process. On the client, `backend_connected` counts successful TCP connections and `backend_failed` counts requests that exhausted their destination choices. `target_denied` counts rejected destination strings. On either side `user_rejected` counts admissions refused due to capacity or shutdown. Counters do not include destination names. A failed listener task now stops the server with an error so systemd can restart it.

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

### Lossy links

For bursts of independent connections, [client-loss.toml](configs/client-loss.toml)
keeps four data carriers open. The normal client starts with one and can expand
on demand. A lost TCP segment can hold up all streams assigned to the same
carrier. Keeping more ready before a burst lets the server spread new streams
across separate TCP connections. Existing streams stay on their original carrier.
This does not remove retransmissions or speed up a single stream by splitting it.

For an existing deployment, preserve the current addresses, credentials and allow
list. Set only `pool = 4` on the client after verifying `sessions >= 4` on both
ends. Keep at least four available data sessions on the server. Validate the
configuration and schedule a client restart because changing the pool interrupts
streams and cannot be hot reloaded. Check `carriers` in both status reports.
Readiness requires only one carrier. Wait for all four before benchmarking.
The installer leaves this sample in the archive and keeps the normal default.
Extra carriers cost sockets, memory, handshakes and heartbeat traffic. Compare
tail latency under your traffic and restore the old pool if it regresses.

For a pre-traffic check, use the optional Python 3.9+ helper in the extracted
archive. Run it as the service user on each host with the matching role file.
The example reads the script on standard input so that the service account
does not need access to the release directory.

```sh
sudo -u wssmux python3 - --config /etc/wssmux/client.toml --minimum 4 --timeout 30 < scripts/wait_pool.py
```

It requires a successful `wssmux ready` check on two different snapshot
timestamps with the same PID and reconnect count, each showing at least the
requested carrier count. Exit 0 confirms the pool, 1 means the deadline
expired, and 2 means invalid arguments or failure to run the binary.
Override `--binary` for a nonstandard installation. The helper does not change
admission, restart services, check backend reachability or move existing streams.
Use this once before sending a burst. Keep normal live-service checks separate
so a temporary loss of one carrier does not take a working tunnel out of service.

For interactive requests that share a tunnel with downloads, the optional
[server](configs/server-mixed.toml) and [client](configs/client-mixed.toml)
samples set `sessions = 8` on both ends and `pool = 8` on the client.
Use `--minimum 8` with the helper on each side before sending a burst.
The installer does not select these samples automatically. Preserve the existing
addresses and credentials, validate both configs and plan for interrupted
streams when restarting. The [mixed traffic experiment](docs/TWO-GUESTS.md#interactive-traffic-during-a-download)
measures interactive latency and download time separately.

### Additional validation

The [two-guest outage test](docs/TWO-GUESTS.md) runs separate Linux guests over a delayed, isolated Ethernet link. It checks both endpoints lose and recover readiness and verifies fresh transfers after a complete interruption.

After generating fixtures and building the release executable, run `python3 -B tests/soak.py --connections 128 --seconds 180 --samples soak.csv` on an isolated loopback host. Each round verifies an 8 KiB echo per persistent stream and a 32 KiB transfer on a new stream. The test checks both endpoints for released streams and connections, rejection counters and reconnects. The optional CSV records counters at warmup, about every five seconds and after connections drain. Linux procfs provides resident memory, cumulative CPU seconds, file descriptors and thread counts. Unavailable resource fields are blank. Use a new filename for each run. Its byte count excludes warmup and counts each echoed payload once. Run only one fixture-based integration script at a time.

The Linux lifecycle test exercises secret permissions, reload, probes, admission and graceful shutdown. It runs under `cargo test --workspace --locked`. The `muxalloc` example uses the instrumented system allocator on stable Rust. Measure timing separately with `muxmeasure`, which uses mimalloc on musl like the server.

On an isolated systemd release runner after package installation and fixture generation, `sudo timeout 240 bash tests/systemd.sh` exercises the installed service template with temporary unit names, loopback listeners and private test credentials. It verifies recovery from snapshot write failures, reload, rejection of an invalid edit, recovery after killing the test client, traffic in each state and runtime directory cleanup. The test reloads the system manager and is intended for disposable runners.

### Local package builds

From a clean checkout, build the release for the intended musl target and use Python 3.9+ to assemble the archive. For example, on a Linux x86_64 build host with the Rust target and musl toolchain installed, run

```sh
arch=x86_64
target="$arch-unknown-linux-musl"
CC=musl-gcc RUSTFLAGS="-C linker=musl-gcc" cargo build --locked --release -p wssmux --target "$target"
python3 scripts/package.py "$arch" "target/$target/release/wssmux" target/dist
(cd target/dist && sha256sum -c "wssmux-linux-$arch.tar.gz.sha256" && sha256sum -c WSSMux-source.zip.sha256)
```

The packager checks the ELF architecture and interpreter, records the current Git commit and exports its tracked sources. Always supply the executable just built from that commit. These checks cannot establish the provenance of an arbitrary binary.
