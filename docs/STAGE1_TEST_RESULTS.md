# Stage 1 test results — 21 December 2026

> Historical baseline at bb36ba0. See the [follow-up validation](STAGE1_TEST_RESULTS.md#follow-up-validation) for the fixes in PR #8.

**Mixed results.** All 128 Rust tests passed. Linux fault injection reproduced connection loss on control failure, mismatched stream limits, and backend saturation. EMFILE delayed the first response until descriptors became available. [Audit, severity and remedies](STAGE1_RELIABILITY_AUDIT.md)

## Provenance and method

- Source at `bb36ba0b17e7fbf9f280bc0849988179d56fca38` on main. Windows x86-64 MSVC Rust 1.100.1 for workspace tests. Linux x86-64 musl release package from [workflow 50688389957](https://github.com/dr-hoseyn/WSSMux/actions/runs/50688389957) with matching head SHA. Archive SHA-256 verified on the lab host as `fdaa58458996dc068a0e5ed7a55888f5a9e49412615bfce19c7c4ff477127561`.
- Linux tests ran on the Linux lab host, Ubuntu 26.04.1, kernel 7.0.0-44-generic, eight reported CPUs, 13,636 MiB RAM, Python 3.14. Both tunnel ends, echo and fault proxies used local loopback. Shared VPS scheduling can affect timings. Tests ran from a temporary directory on the Linux lab host, removed after the runs.
- Shell soft/hard NOFILE were 1,024/524,288. Child limits were adjusted per scenario. The service template declares 262,144. A deployed production process's limits were unavailable. No global limit changes or installed service changes.
- Timings are single observations. The Linux client and server used the release binary. The Windows application build first ran out of disk space. Cleaning local build artifacts and disabling incremental builds and debug symbols produced a working dev binary. No project dependency changes.
- No production code fix applied. Before/after production-fix metrics are inapplicable. Comparisons below change test conditions. Exit zero on a measurement harness means it completed, even when individual transfers failed.

## Executed tests

| Entry point | Result | What was observed |
|---|---|---|
| `cargo test --locked --workspace --lib` | PASS | 30 library tests, included again below |
| `bash fixtures/generate.sh` then `cargo test --locked --workspace -- --test-threads=1` | PASS | 128 passed, 0 failed, 0 ignored. App 24, engine 23, protocol 12, smux 41, transport 8, WebSocket 20 |
| Windows temporary pair using tests/lab.py | PASS | 137 verified 8 KiB transfers, batches 1, 8 and four of 32. Held 32 then released to zero streams. Missing backend caused ConnectionResetError. Restored echo rounded to 0.0000 s. New echo 47 ms after client relaunch |
| `tests/descriptors.py` | PASS twice | Per-role admission, probe, retained echo, release and forced EMFILE. See table |
| `tests/recovery.py` | PASS | Health refreshed and cleared, five refused primary attempts in 4.2 s, backup data on original control. Client FDs 12 before and 12 after four route replacements |
| `SILENT=1 python3 -u tests/lab.py` | PASS | Data-only, control, simultaneous outage, preference change with live flow, silent path and cold backup |
| `tests/admission_recovery.py` with repository fixtures | FAIL | Assertion at line 181. Instrumented repeat identified SSLCertVerificationError because the CA lacked key usage |
| Same script with temporary strict CA | PASS | Adding only `-addext keyUsage=critical,keyCertSign,cRLSign` to root creation allowed the unmodified script to complete |
| Custom control-only and asymmetric capacity probes | FAIL for established stream survival | All eight existing streams lost on control-only failure. Both healthy streams lost on receiver slot overflow |

The Rust run covered concurrent churn, cancellation of queued work, permit and buffer release, detached slot wakeups, short reads, partial writes, cancelled first writes, reset before acceptance, simultaneous abort, TLS and WebSocket boundaries, silent carrier expiry, and Go reference vectors. It ran once serially across tests, including tests that create their own concurrent work.

## Descriptor limits and recovery

Set WSSMUX_BIN to the verified executable and run `python3 -u tests/descriptors.py` after fixture generation. Repeat with `FD_TEST_CARRIERS=82 FD_TEST_SOFT=256`. Each row limits only the listed child. All had configured limit 16,384. FD values are saturation snapshots.

| Soft | Role | Carriers | Admitted | Open FD | Excess rejected | Accept errors during ordinary saturation | Echo probe after release |
|---:|---|---:|---:|---:|---:|---:|---:|
| 128 | Server | 2 | 73 | 89 | 8 | 0 | 4.3 ms |
| 128 | Client | 2 | 49 | 63 | 8 | 0 | 7.8 ms |
| 256 | Server | 82 | 109 | 205 | 8 | 0 | 5.8 ms |
| 256 | Client | 82 | 73 | 167 | 8 | 0 | 5.7 ms |

The script verified existing echo traffic and a separate authenticated probe at saturation. After draining, the server soft limit dropped to 3 for approximately 400 ms. Both runs reported 16 accept errors and same-PID recovery. Logs showed errno 24 on both hub and mapped ingress in the first run.

An extended copy replaced the 400 ms wait with a one-second read deadline on the queued two-byte echo and another 250 ms pause. The read expired at 1.001 s. Status publication logged errno 24. After restoring the original limit the same reader received the expected bytes in 31.3 ms. The same process reported 50 accept errors. This isolates an application response timeout after successful TCP connect. Backlog overflow and system-wide ENFILE were not induced.

## Churn and cleanup on Linux

Temporary asyncio harnesses reused `lab.start`, `lab.transfer`, `lab.ready` and `lab.echo`. Two workers per role, sessions 16, floor 1, per 1,024, dial 3 s. Each batch launched concurrent 8,192-byte random echoes with write EOF, byte equality and final EOF checks under 8 s per transfer. Held users separately exchanged two bytes and stayed connected for a status sample. A short wait after close allowed status refresh.

| Concurrent attempts per batch | Failures in order | Total failures |
|---|---|---:|
| 8, 32, 96, 192, 192, 192 at soft 1,024 | 0, 0, 0, 0, 0, 0 | 0 / 712 |
| 64, 256, 512, 1,024, 1,024, 1,024 at soft 4,096 | 0, 0, 1, 262, 371, 425 | 1,059 / 3,904 |
| Repeat high ramp, explicit echo backlog 100 | 0, 0, 80, 366, 251, 355 | 1,052 / 3,904 |
| Repeat high ramp, explicit echo backlog 4,096 | 0, 0, 0, 0, 0, 0 | 0 / 3,904 |

The two explicit-backlog repeats counted exception types. All 1,052 failures were ConnectionResetError. Both roles ended both repeats with zero fd_accept_errors, rejected_users, queue_full, reconnects and data_timeout. This supports a backend queue sensitivity diagnosis. No individual backend syscall traces were collected.

### Resource snapshots

Pairs show server / client. CPU is cumulative process user plus system time from /proc at 100 ticks/s. RSS is VmRSS in KiB. FD and thread counts use /proc/PID/fd and task. WSSMux status supplies connections, streams and carriers at roughly 1 s resolution. Each row had three OS threads per role and zero recorded accept errors. Samples can miss transient peaks.

| Ramp and phase | CPU seconds | RSS KiB | Open FD | Connections per role | Streams per role | Carriers per role |
|---|---|---|---|---:|---:|---:|
| 192 baseline | 0.01 / 0.02 | 16016 / 15968 | 14 / 12 | 0 | 0 | 1 |
| 192 held | 0.46 / 0.50 | 23496 / 21664 | 213 / 211 | 192 | 192 | 8 |
| 192 drained | 0.49 / 0.53 | 23240 / 21664 | 21 / 19 | 0 | 0 | 8 |
| 70 s later | 0.60 / 0.63 | 24208 / 21156 | 14 / 12 | 0 | 0 | 1 |
| 1,024 baseline | 0.01 / 0.01 | 15920 / 15968 | 14 / 12 | 0 | 0 | 1 |
| 1,024 held | 2.93 / 2.90 | 27488 / 37236 | 1045 / 1043 | 1024 | 1024 | 8 |
| 1,024 drained | 3.11 / 3.04 | 26972 / 34996 | 21 / 19 | 0 | 0 | 8 |
| 5 s later | 3.12 / 3.05 | 26972 / 34996 | 21 / 19 | 0 | 0 | 8 |

Baseline-to-drain combined CPU averaged about 12.2% of one core over 8.088 s and 50.3% over 12.197 s respectively, including waits and excluding the generator. FD counts returned to baseline after idle retirement in the smaller run. RSS remained 8,192 / 5,188 KiB above baseline. The larger run ended before idle retirement. Both runs then opened one active echo, sent server SIGTERM and observed server exit 0 with user reset after 5.059 and 5.012 s respectively.

## Recovery observations

- The Linux lab measured 88.7 ms to echo after data-only loss, 491 ms upper bound after IPv4 control loss, 3.035 s upper bound for simultaneous loss including a deliberate one-second outage, 12.234 s to the first backup link after silence and 12.241 s to verified echo.
- With the corrected CA, four half-closed users exhausted limit 4. Excess TLS reset. Release to success took 20 ms. With control present and data gated a single user reset at 12.003 s. Of 144 concurrent requests, 128 succeeded and 16 reset. All 24 fresh requests succeeded within 968 ms of opening the gate. IPv4 primary and IPv6 backup reconnection passed.
- A custom lab.Route proxy retained two data links and closed only the first connection after eight verified echoes. Eight resets occurred within 3 ms, zero old data links remained and a new echo completed 430.2 ms from the cut.
- On one carrier, server per=1024, client limit=per=2, the third echo and both rechecks reset. A subsequent fresh probe took 16.1 ms. With client limit=2 and per=1024 the third reset while both live users echoed again. Two preliminary comparison harnesses exited with errors, one on an early excess connect reset and one probing while both slots were held. The corrected harness handled connect-time rejection and released both users before probing. Fresh echo took 6.9 ms after a 300 ms settling wait.

## NOT TESTED

- Host-wide ENFILE, sustained accept backlog overflow, true TCP SYN timeout, and live production FD history. Child-scoped pressure kept the shared host usable.
- Exact production Tokio task counts, per-tier checked-out bytes, and per-session buffer high-water marks. Release snapshots omit them. Workspace grant and retention tests passed. Thread count and RSS are separate measures.
- Long-term leak slopes, allocator attribution, multi-hour tests, maximum sustainable concurrency, full 65,536-user scale and fleet-wide retry synchronization. Outside the Stage 1 time box.
- WAN loss and latency, cross-host throughput, kernel fault injection, real resolver stalls, mixed production peer versions and the two optional variant patches. Loopback and fixture vectors cover a narrower environment.
- Production changes and their before/after effects. The only modified inputs were temporary harnesses, lab configuration and the diagnostic CA.

## Follow-up validation

PR #8, runtime revision `63f2355e4cccff829183e4c188fd7bcf8221fd21`. The [Linux test workflow](https://github.com/dr-hoseyn/WSSMux/actions/runs/50780605453) and both [release package builds](https://github.com/dr-hoseyn/WSSMux/actions/runs/50780604371) passed. Local Windows serial workspace run passed 131 tests. Formatting and Clippy with warnings denied passed. The Linux lab verified the x86-64 archive SHA-256 `ba2ad3a0a38ff58cfcf804a4e9081f1fd29641a5b5283ad6c53a20d9757594fb`. ARM64 was built only.

| Finding | Baseline | Follow-up |
|---|---|---|
| C1 control loss | 8/8 reset | 8/8 echoed again while a fresh user succeeded. Both previous data links closed after users departed |
| C2 excess stream | Third SYN also broke two live streams | A one-slot receiver retained the live stream through eight excess attempts in both FIN and negotiated reset modes. Reopen succeeded |
| C3 pressure | Forced EMFILE produced 16 accept errors | At five free FDs the mapped accept paused and resumed with zero new accept errors. Forced soft limit 3 still produced 9 errors and recovered in the same process |
| H1 half-close | Stalled replies occupied all four slots until released | Explicit one-second inactivity budget expired and the gauge returned to zero. The new 300 s default was not timed end to end |
| H2 backlog 100 | 1,052 failures / 3,904 | 209 / 3,904 with concurrency limit alone at 124af41. All 209 counted as backend timeouts. With pacing, 0 / 3,904 |
| H2 backlog 4,096 | 0 / 3,904 | 0 / 3,904 after both changes |
| M1 receive budget | Per-carrier credit only | The 8 MiB test budget yielded 2 MiB per carrier with two configured sessions and two overlap slots |
| M2 retries | Five refusals in 4.2 s | Three attempts in the CI sample. Unit checks cover jitter bounds and stability. Multi-host timing remains untested |
| L1 strict CA | Python 3.14 rejected the root | New fixture generated successfully. Linux CI passed the full admission test with 128 queued successes, 16 resets and 24 fresh successes |

The release comparisons reused the original high ramp and 8 KiB payloads on the same lab host. All batches used a local echo listener, with one run per backlog per code revision. The intermediate parallelism sweep at backlog 100 produced 83, 138 and 11 failures at 16, 4 and 1 concurrent setups respectively. Limiting in-flight connects alone did not reliably protect the backend queue.

| Final backlog | End RSS KiB server / client | CPU seconds since start server / client | End FDs | Sampled peak charged bytes server / client |
|---:|---|---|---|---|
| 100 | 23420 / 33036 | 3.16 / 3.36 | 21 / 19 | 0 / 7561216 |
| 4096 | 31804 / 34964 | 2.84 / 3.19 | 21 / 19 | 368640 / 8192 |

Both snapshots after a two-second settling period showed eight carriers per side, zero active users and streams, three threads per side and zero backend failures. A zero sampled peak can miss short payloads. Pacing trades burst latency for controlled arrival rate. The measurements do not establish sustainable throughput.

The 82-carrier run with soft limit 256 admitted 109 users at 205 FDs on the server and 69 at 163 FDs on the client. Each rejected eight excess users while the probe and held connections survived. The client now reserves eight extra FDs for overlapping generations, reducing its worst-case dual-stack user allowance by four. CI observed data-only recovery in 83 ms, a control recovery upper bound of 567 ms and a silent-path echo in 12.20 s. These CI timings and the original VPS timings come from different environments.

At this earlier revision the production service was not deployed. Sustained host-wide exhaustion, correlated fleet outages, long-term retention, mixed-version drain behavior and the full 60-second drain expiry were NOT TESTED in that run. See Stage 1.2 below for later coverage.

## Follow-up on backpressure and consecutive control loss

After integrating main at `6b4deb7`, the tests below exercised the merged runtime from `5a3e8ae`. The high-ramp VPS measurements above belong to the earlier runtime revision `63f2355`.

### Refusal delivery under a blocked writer

The Rust test `stalled_writer_answers_every_excess_syn_in_order` runs the smux receive and send drivers with in-memory duplex I/O. It fills the only slot, queues 1,024 excess SYNs with one payload byte each, and permits just one eight-byte output frame to fit. With the writer blocked on its second response, ID 9 remains pending for 25 ms and the existing slot receives no later payload. Once reads resume, every rejected ID gets exactly one response in order. A final byte on the live stream arrives intact and only that byte remains charged. All four combinations of v1/v2 and FIN/negotiated reset passed locally, totaling 4,096 checked responses.

The one-element field backpressures the sole reader. It waits inside incoming on the current SYN until capacity is signaled. Later frames on the same carrier wait too. This test assumes eventual writer progress. A permanent transport failure can end the carrier before the replies are delivered.

### Consecutive control cuts and mixed peers before Stage 1.2

The Windows loopback run used two data carriers per generation, smux v2, eight active user sockets, and verified echo bytes. Server and client status counters agreed at each settled sample. The test proxies control independently from data. After recovery every pairing completed a fresh 131,073-byte round trip and EOF check. The Windows runner used process termination for teardown.

| Server / client | Cut | Live original users | Data carriers per peer |
|---|---:|---:|---:|
| Current / current | Before | 8 | 2 |
| Current / current | First | 8 | 4 |
| Current / current | Second, 1.032 s after first | 0 | 2 |
| Base 6b4deb7 / current | First | 0 | 2 |
| Current / base 6b4deb7 | First | 0 | 2 |
| v0.2.0 db0db7d / current | First | 0 | 2 |
| Current / v0.2.0 db0db7d | First | 0 | 2 |

At the time, in `app/src/client.rs::generation`, assigning a new retiring JoinSet dropped the older set and cancelled all remaining relays in it. The second cut therefore lost all eight generation-one streams before the 60-second allowance expired. A mixed pair can establish and re-establish service. The older peer still tears down its data sessions on the first control loss. Stage 1.2 replaces this single-generation policy.

Run `WSSMUX_BIN=target/debug/wssmux python3 -B -u tests/generations.py /path/to/previous/wssmux` on Linux with the generated PKI. Additional binary arguments repeat both role directions. CI builds the previous published tag separately.

## Stage 1.2 multi-generation retirement

**Before and after.** The previous JoinSet replacement lost 8 of 8 on cut two. [Linux CI at 3f7c6bf](https://github.com/dr-hoseyn/WSSMux/actions/runs/50785439436) ran the real TLS/WebSocket and smux v2 binaries with two sessions and a pool of two. It passed the workspace suite, formatting, Clippy, generations, tuning, deployment, descriptors, recovery, ordinary and striped reliability, admission recovery, silent-path lab and stripe tests.

| Server | Client | Original users after control loss | Fresh traffic after replacement |
|---|---|---|---|
| Stage 1.2 | Stage 1.2 | 8/8 at cuts 1, 2 and 3 | Passed after each |
| v0.2.0 db0db7d | Stage 1.2 | 0/8 at cut 1 | Passed |
| Stage 1.2 | v0.2.0 db0db7d | 0/8 at cut 1 | Passed |
| v0.2.0 db0db7d | v0.2.0 db0db7d | 0/8 at cut 1 | Passed |

- **A.** The proxy cut only control. The original TCP pairs completed 197 continuous rounds by cut three. The two original data links and backend socket identities stayed intact. Only the expected fresh user created another backend connection per cut. Each pair also completed a fresh 131,073-byte round trip and EOF check.
- **B.** One user in each of three generations exchanged correct bytes. Closing the middle user left the oldest working. Retiring generations fell from two to one to zero. Separately, four active carriers with one user each exhausted the budget. Exactly one pressure retirement ended one of the two oldest users. Both newer users survived and the fresh path worked. The pool returned to two current carriers after release.
- **C.** Five cycles of eight users each retained all eight through each cut. Both peers reached four carrier slots, then returned to two with zero retiring carriers. No FD accept errors or pressure pauses were reported. The separate descriptor test forced EMFILE and recovered in the same process.
- **D.** Active echo ended 60.018 seconds after the cut. FD and task counts returned to baseline. With users on two retiring generations, SIGTERM shutdown completed with zero exit codes, stopped snapshots, no held carrier or user permits, no remaining process entries, proxy links or backend sockets.
- **E.** The mixed pairs reconnected and cleaned up. Old peer behavior limits preservation. No new handshake field was introduced.

### Linux churn samples at 3f7c6bf

| Peer | Open FDs idle / overlap / released | Tokio tasks idle / overlap / released | Idle RSS KiB before / after |
|---|---|---|---|
| Server | 15 / 25 / 15 | 12 / 28 / 12 | 11,464 / 12,032 |
| Client | 13 / 23 / 13 | 8 / 24 / 8 | 11,760 / 12,108 |

FD counts came from procfs. Task and RSS values came from the status snapshots. These are settled samples, so brief peaks may be missed. The semaphore enforces the carrier ceiling independently of sampling. Idle RSS rose monotonically by 568 and 348 KiB respectively. These five samples cannot distinguish allocator retention from a small leak.

### Fixed deadline, lower FD ceiling and live allocations

[Linux generation tests at 3aa652e](https://github.com/dr-hoseyn/WSSMux/actions/runs/50786252284) passed with both peers launched under NOFILE 128. This revision gives the server 250 ms to observe a carrier close racing a replacement handshake. Test D now cuts control again at about ten seconds. The original user must expire 59–65 seconds from the first cut. Windows loopback measured 60.094 seconds and passed all three v0.2.0 pairings. Windows teardown used process termination. The SIGTERM checks are Linux-only.

The optional existing profile-alloc feature measures requested heap bytes minus released bytes, including reallocations. Build with `cargo build --locked -p wssmux --features profile-alloc` and run `WSSMUX_BIN=target/debug/wssmux python3 -B -u tests/generations.py --heap-churn` on glibc Linux. The CI step runs separately after the default binary suite. At equal idle load after each cycle it rejects a strictly increasing live heap series or a spread of 64 KiB or more. The first Windows profile run measured server bytes of 498714, 499217, 498714, 498714, 498714 and client bytes of 491921 in all five samples. Local formatting, Clippy with warnings denied and all 139 workspace tests passed.

**Limits.** Heap counters are sampled across threads and exclude allocator slack, native libraries and kernel buffers. The RSS guard checks for large increases. Long-term memory retention, simultaneous asymmetric cuts with delayed FIN beyond the grace period, fleet-wide reconnects and sustained host-wide ENFILE remain unverified. These results do not establish production readiness.

## Stage 1.1 baseline comparison and regressions

| Scenario | bb36ba0 | Updated checkout |
|---|---|---|
| Windows control-only cut, two carriers | 8/8 reset, neither carrier survived, fresh echo at 0.641 s | 8/8 survived each of three cuts, both original data links retained, fresh echo after each cut |
| Windows mixed roles using exact bb36ba0 | Both baseline roles lost 8/8 | Either role at baseline lost 8/8 and fresh traffic succeeded after replacement |
| Windows third user, one carrier, two receive slots | 0/2 original users survived | 2/2 retained. With one freed slot exactly one of four concurrent requests succeeded. Fresh echo on same carrier after cleanup |
| Windows silent proxy, first backup / echo | 12.203 / 12.343 s | 12.234 / 12.313 s |
| Linux real EMFILE, server soft limit 3 | Audit observed a new echo waiting for restoration | Held relay echoed during pressure. Queued new echo, probe and fresh status recovered in the same process. Nine accept errors in the first run |
| Rust workspace, serial test execution | 128 passing in the historical audit | 140 passed locally. Both FIN and negotiated reset modes passed concurrent over-capacity checks |
| Linux small-backlog diagnosis | Audit recorded 1,052 resets at 100 and zero at 4,096 | Instrumented baseline repeat held accept batch size constant. Peak backend queues 101 and 1,024. Kernel listen overflows 10,581 and zero |

The two-slot regression failed its retained-user assertion on the separately rebuilt baseline. Windows process termination tested data behavior and cleanup on disconnect. Linux descriptor and reliability scripts ran in a disposable Ubuntu guest. The emulated backlog run also recorded user-space deadlines at large backlog and does not provide production throughput figures. [Method, ownership rules, regression commands and remaining limits](STAGE1_1_FIX_REPORT.md)

### VPS repeat with fixed accept batch size

Linux 7.0.0-44, musl development builds, 3,904 transfers per trial. At backend backlog 100 the baseline lost 178 and 138 users across two runs. The updated checkout lost 1,014 and 1,250. At 4,096 both builds passed both runs. In the 1,250-reset run, the client reported exactly 1,250 backend timeouts. Tunnel admission and FD counters showed no errors. The worker-based repeat below supersedes this comparison for a responsive backend. See the [VPS measurements](STAGE1_1_FIX_REPORT.md#vps-replication-on-linux-700-44) for kernel counters and limitations.

The VPS also passed the descriptor, two-slot, and control replacement tests. Nine accept errors accrued during the forced server limit reduction. The held user echoed throughout, and the queued connection, probe, FD count and status recovered after restoration.

After correcting a test race that could leave an echo response unread during pump cancellation, the VPS generation suite passed three consecutive cuts with 8/8 users intact, 137 rounds, five cleanup cycles, expiry at 60.067 s and clean shutdown. Each pairing with bb36ba0 lost all eight on the first cut and accepted fresh traffic. Control continuity requires upgraded peers at both ends.

### Isolated sampler and final candidate

The original synchronous /proc/net/tcp scan ran in the same event loop as the echo server. The revised Linux test samples in a worker and stops scanning at the listener. It keeps the same accept batch size and eight-second per-transfer deadline. Use `python3 -B -u tests/backlog.py --check` with WSSMUX_BIN set and soft NOFILE 4096.

| Backlog | Rebuilt bb36ba0 failures | Candidate first run | Candidate second run |
|---|---:|---:|---:|
| 100 | 5 / 3,904 | 0 / 3,904 | 0 / 3,904 |
| 4,096 | 0 / 3,904 | 0 / 3,904 | 0 / 3,904 |

The updated client recorded zero backend timeouts across 15,616 transfers. At backlog 100 the host still recorded 276 and 341 listen overflows. Successful transfers can include TCP retransmission. Both workload and instrumentation affect this result. A backend that blocks its own accept loop can still suffer losses.

The final candidate passed the VPS descriptor, two-slot and reliability tests. The local Rust suite passed 141 tests, including the new pacing deadline regression. Formatting and Clippy with warnings denied passed.
