# Linux admission under resource pressure

Reviewed against WSSMux 0.3.1, commit `278febb`.

## Architecture

* Startup still uses `tuning::Settings` to size the pool and `descriptors::Budget` to clamp local users. The advertised capacity, per-map waiting limits, backend dial semaphore, carrier permits, handshake priority, protocol and configuration schema are unchanged.
* Previously, only mapped listeners observed the 250 ms NOFILE monitor. A burst could use the remaining descriptors before the next poll. The client had only its initial descriptor budget. Automatic sizing used total memory, with no live check for sibling processes or socket and queue growth.
* Both roles now poll the same monitor alongside the service future. Each sample runs on Tokio’s blocking pool with no new dependency. Only new users consume atomic credits after the existing user permit and maintenance checks. Carrier, control and resume paths bypass this gate. A new stream that cannot be admitted is reset before a backend dial. The server keeps the existing watch channel for pre-accept FD pauses. A paused listener can leave users in the OS backlog. Those users have not been rejected.
* Linux takes the first sample before starting either role. Subsequent filesystem reads run on the blocking pool, one sample at a time. Consuming the final credit requests an earlier sample, with a 50 ms minimum delay after the previous sample. The regular delay remains 250 ms. A rejection never grants speculative credit.
* Linux reads the live soft RLIMIT_NOFILE via `/proc/self/limits`. Reserve the existing eight transient descriptors plus the existing carrier overlap allowance and restore with four spare slots above reserve. A server admission costs one FD and a client admission budgets two for a possible address race. On older kernels the startup cap remains the primary protection. Directory enumeration is limited to startup, changed limits and paused recovery.
* Available memory is the smallest of host MemAvailable and the estimated headroom of each visible finite cgroup v2 ancestor. Linux discovers visible cgroup mounts from `/proc/self/mountinfo` and checks the current membership on every sample. For each cgroup, subtract adjusted memory.current from memory.max. The adjustment discounts inactive file cache after subtracting dirty and writeback pages. Current usage already includes charged kernel sockets and resident carrier, stream and replay storage. Use the existing 384 KiB planning estimate for incremental work between samples, including relay, stream and socket buffering. Reserve one such allowance per possible overlapping carrier plus control. This is an estimate, not preallocated memory or a worst-case window guarantee.
* Refresh uses the smaller FD and memory allowance and deducts concurrent admits during sampling. A short-lived user returns its semaphore permit immediately. New resource credits wait for the next sample because the kernel may still charge the socket. No per-user filesystem calls, allocations or locks are added.

## Status

Existing fields include `fd_soft_limit`, `fd_current_limit`, `fd_open`, `fd_paused`, `fd_pauses`, `fd_accept_errors`, `effective_limit`, `rejected_users`, `maintenance_rejected` and `queue_full`. New fields are additive.

| Field | Meaning |
| --- | --- |
| memory_limit_bytes | Minimum visible physical or cgroup ceiling |
| memory_available_bytes | Minimum observed headroom before recovery allowance |
| memory_recovery_bytes | Planning allowance for recovery |
| memory_pressure | Insufficient memory credits for another new user |
| resource_remaining | Local permits limited by sampled credits and pauses. Peer, assignment and queue limits may further reduce admission |
| fd_rejected, memory_rejected | Cumulative resource-specific subsets of rejected_users |

Missing measurements can be null. Samples are approximate and may differ in age. The service readiness check also considers zero resource capacity. Existing non-Linux admission remains semaphore-based.

## Reproduction

Use an isolated Linux host with cgroup v2, Rust 1.100.1, Python 3.11 or newer, psutil and OpenSSL. The cgroup test needs a writable delegated parent with the memory controller enabled. Use the same test harness for both binaries. Keep the original build outside the target directory when rebuilding.

```sh
sh fixtures/generate.sh
ulimit -Sn 131072
cargo test --locked --workspace
cargo build --locked --release
export WSSMUX_BIN="$PWD/target/release/wssmux"
timeout -k 5 590 python3 tests/resource_load.py "$WSSMUX_BIN" 10000
timeout -k 5 590 python3 tests/resource_load.py "$WSSMUX_BIN" 25000
timeout -k 5 590 python3 tests/resource_load.py "$WSSMUX_BIN" 25000 --gigabit
timeout 135 python3 tests/descriptors.py
timeout 90 python3 tests/fd_burst.py
timeout 100 python3 tests/memory_pressure.py
timeout 100 python3 tests/reliability.py
timeout 250 python3 tests/resume.py "$BASELINE"
timeout 150 python3 tests/admission_recovery.py "$WSSMUX_BIN"
```

Set `BASELINE` to the original binary and `WSSMUX_TEST_CGROUP` to the delegated parent. To measure the original behavior, set `WSSMUX_TEST_BASELINE=1` only for the FD burst and memory pressure scripts with `WSSMUX_BIN` pointing to that binary. This skips assertions specific to the new gate.

## Limits and operating risks

* This protects new admissions. Active users can still grow kernel buffers or replay queues faster than sampling, and in-flight backend dials and concurrent handshakes can consume additional FDs. Sudden reductions below current usage may still cause EMFILE. Preserve OS and container margins.
* The memory estimate is independent of the full negotiated window. An overloaded stream can use more than its planning allowance. A large short-lived burst or file cache outside the clean inactive estimate can cause transient rejection. If memory.stat is unavailable or inconsistent, admission uses the full memory.current for that group. Memory admission reads cgroup v2.
* The test network is loopback. The load generator holds all streams open, transfers payload on 16 and verifies the reverse path on every stream after the bulk phase. It does not model 25,000 simultaneously busy streams, WAN loss, production RTT or a long soak. The measurements are single trials. Variation in short bursts does not establish a throughput or efficiency gain.

## Measured results

Linux 7.0 x86-64 lab VM, 8 vCPUs, 13,636 MiB RAM, Rust 1.100.1 release profile. Both binaries used the same toolchain, TLS, 16 carriers, 4 workers per peer, 30,000 configured users and a process soft NOFILE of 131,072. All scenarios used loopback. Each run had an external 590-second timeout with a five-second kill grace and an internal 570-second watchdog.

The uncapped runs sent 512 MiB. Paced runs targeted 1 Gbit/s for 30.2 seconds at 25,000 connections. CPU is combined process CPU seconds per wall second during bulk transfer. RSS and FD counts sum both peers after verification. Latency measures the sequential one-byte reverse transfer on each established connection after the bulk phase. The generator is excluded from process metrics.

| Scenario | Version | Verified | Mbit/s | CPU cores | RSS MiB | FDs | p50 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10000 | before | 10,000 | 2,452.6 | 5.95 | 400.3 | 20,056 | 0.425 | 0.695 |
| 10000 | final | 10,000 | 3,022.9 | 6.76 | 409.5 | 20,056 | 0.469 | 0.754 |
| 25000 | before | 25,000 | 2,980.9 | 6.87 | 940.6 | 50,056 | 0.431 | 0.713 |
| 25000 | final | 25,000 | 3,178.2 | 7.04 | 887.9 | 50,056 | 0.447 | 0.719 |
| paced | before | 25,000 | 1,000.0 | 4.57 | 841.2 | 50,056 | 0.530 | 0.787 |
| paced | final | 25,000 | 1,000.0 | 4.62 | 840.4 | 50,056 | 0.514 | 0.781 |

### Pressure and recovery

* With 24 free descriptors and a burst of 64 users, baseline admitted 24 and exhausted the limit. One accept failed with EMFILE and a status write failed. The final binary admitted 8, recorded 56 FD rejections, retained 16 spare descriptors and had zero accept errors. The existing connection survived and a fresh transfer succeeded after restoration.
* With a disposable server moved into a new cgroup with 3 MiB incremental headroom, baseline completed 20 of 20 new transfers. The final binary rejected all 20 below its 3.375 MiB recovery allowance. The established connection survived, there was no OOM kill and a fresh transfer completed 0.256 s after release. This tests admission at the reserve boundary. It does not demonstrate that the baseline would have OOMed.
* Three successful repetitions of the Linux descriptor suite covered soft limit 128, overload, deliberate reduction below existing usage, live client pressure and same-process recovery. During development the queued user reset on recovery if a listener woke before the monitor published credits. Publishing credits first fixed the regression.
* Control replacement retained eight users. Mixed versions worked in both roles. Carrier resumption preserved three backend connections on each protocol version and the silent path test recovered.

Raw load measurements are in [results/resource-admission.json](../results/resource-admission.json). The production benefit demonstrated here is bounded admission with preserved headroom. Leave existing rate, pool and carrier tuning unchanged.

### Verification

The final workspace passed 175 Rust tests on Linux and 172 on Windows. The Windows application also passed Clippy with warnings denied. The Linux executable was built with the GNU Rust target and Zig 0.13.0 as the C compiler and linker targeting glibc 2.36. SHA-256 of the tested executable is `719bba95f87842d98015c653c41fe16a8156fabbffbafffa56e386a9c34d9888`.

At equal offered load CPU was about 1.1% higher and RSS was within 1 MiB. At 10,000 users the short unpaced trial showed higher CPU, RSS and latency as well as higher throughput. No general performance improvement can be inferred. The fixed-rate trials had light pressure-test setup activity during connection establishment. No second high-volume load generator ran alongside them.
