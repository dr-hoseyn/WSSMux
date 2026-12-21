# Stage 1.1 reliability fix report

Comparison baseline `bb36ba0b17e7fbf9f280bc0849988179d56fca38`. The available Stage 1 checkout had advanced to `921889e`, which contains PR #8 and the Stage 1.2 correction for consecutive control cuts. This pass retained those implementations, rebuilt the requested baseline separately, and changed pressure sampling, test coverage and the associated documentation. No wire fields, retry timings or listener backlog settings changed in this pass.

**Backlog follow-up.** The original queue sampler blocked the asyncio loop that drained the backend. The revised test moves sampling off that loop. The original measurements below describe a stalled backend. See the final section for the repeat with isolated sampling.

## Findings and disposition

| Finding | Cause at baseline | Result and recovery behavior |
|---|---|---|
| P0 control loss | Both roles scoped data tasks to the control epoch. Server control cleanup requested epoch stop. The carrier accept wait and the assigned forwarding operation both observed that token, causing session shutdown. On the client, generation exit called epoch.request_stop() before joining the data tasks. | Windows loopback at baseline lost all eight echoes within 47 ms and both data sockets closed. At the updated checkout, two original carriers and eight users survived three consecutive cuts, with a new transfer on each replacement. The final Windows run completed 156 rounds by cut three. |
| P0 stream exhaustion | The sender's per-carrier assignment ceiling could exceed the receiving session's slot ceiling. The receiver propagated a full slot table from incoming SYN handling to the carrier driver as a fatal error, before per-user admission ran. | With one carrier and a two-slot receiver, a third request killed both original users on the rebuilt baseline. The same test on the updated checkout rejected the third request, verified both original echoes, then admitted another user on the original carrier. |
| P0 descriptor exhaustion | Startup budgeting cannot cover subsequent limit reductions. Accept and status-file replacement each need a descriptor. The existing follow-up pressure gate also treated an unreadable FD count as a recovery sample. | An unknown measurement now leaves the gate in its prior state. EMFILE/ENFILE reading limits raises pressure. Measured headroom below eight pauses mapped accept and at least twelve permits resumption. An already-open relay uses its existing descriptors. See Linux validation below. |
| P1 silent path | The proxy drops bytes without closing TCP. Negotiated control reads use a 12 s deadline since the last complete control message, with 3 s beats. The proxy continues reading, so the control writer can complete before its 10 s write bound. A subsequent control retry starts with a nominal 400 ms delay, and data retry scheduling starts at 250 ms. Negotiated data carriers also expire after 12 s with 4 s beats. Neither socket receives a close frame or immediate TCP error. | Windows baseline first backup / verified echo took 12.203 / 12.343 s. The updated checkout took 12.234 / 12.313 s. The original Linux audit observed 12.234 / 12.241 s. Most delay precedes the backup connection. These timestamps cannot distinguish which of the two watchdogs fired first. Shortening either deadline needs evidence about healthy delayed paths. |
| P1 backend backlog | The changed listener belonged to the echo backend. Backend connect starts can outpace its accept loop. The original asyncio backlog setting also changes the maximum accepts per callback. | Historical Linux baseline lost 1,052/3,904 at 100 and 0/3,904 at 4,096. Tunnel FD, admission and queue error counters stayed zero. Prior follow-up counted 209 backend timeouts with a dial concurrency cap alone, and zero failures at both backlogs after pacing starts. Per-reset attribution from the original run is unavailable. |

## Ownership and interoperability

The server limits new assignments to the current epoch and checks ownership again around upgrade and prelude. Each assigned stream releases its own load when dropped. The client owns its carrier task set across control generations, including retry sleeps. Old generations stop accepting work and drain until idle, failure, shutdown or their original 60 s deadline. A later control recovery cannot extend the deadline. The observed expiry was 60.063 s. All generations share a carrier budget. Under full-budget pressure the implementation can retire an occupied old carrier to admit a replacement. Prior mixed-release tests documented in the audit show that an older peer can still end the original users on the first cut. Payload is never replayed.

At the smux receiver a mutex serializes slot registration. A full table queues one refusal using negotiated reset or legacy FIN. The reader backpressures additional refusals and consumes rejected payload without creating another slot. A refusal leaves existing slot and receive-credit accounting intact. Dropping accepted streams releases capacity for fresh opens.

## Implementation and regression inventory

| File / function | Change in this pass |
|---|---|
| `app/src/descriptors.rs` · `refresh`, `pressure_sample` | Preserve pressure on an unknown sample, reject incomplete procfs enumeration, and use the eight/twelve hysteresis thresholds only with measured headroom. The unit test covers missing counts, the resume boundary, and EMFILE. |
| `smux/tests/multiplex.rs` · `excess_syn_refuses_only_the_new_stream` | Keep two live streams, launch overlapping extra opens, verify both remain usable and receive credit returns to zero, then release and reopen. Runs with reset and FIN. |
| `tests/stream_capacity.py` · `run` | New real-peer regression covering a third TCP user, original carrier identity, retained echo, reopening, and four concurrent requests racing for one released slot. |
| `tests/lab.py` · `start`, `stop` | Expose receiver per-carrier capacity to the harness and accept the Windows process termination exit code during teardown. |
| `tests/generations.py` · `consecutive` | Finish the current round of echo reads before the final payload check. A slow guest exposed a harness race where cancellation could leave the preceding response unread. |
| `tests/backlog.py` · `trial`, `drops`, `depth` | Add a standalone Linux comparison with fixed accept batch size, kernel queue sampling, per-batch failures and per-role status counters. |
| `tests/descriptors.py` · `exercise` | Hold an echo across real EMFILE, check pending ingress, bound retries by elapsed time, verify probe and queued transfer after restoration, and check the server returns to its pre-pressure FD count. |
| `.github/workflows/test.yml` | Include the two-slot real-peer regression alongside the Linux descriptor test. |

Inherited runtime implementations are in `app/src/client.rs` (`connect`, `generation`, `data`), `app/src/server.rs` (`incoming`, `Pool::acquire`, `forward`, `listen`), `app/src/main.rs` (generation retirement and carrier budget), `smux/src/lib.rs` and `wire.rs` (slot registration, incoming frames and refusal writing), and `app/src/relay.rs` (`connect_target`, `Pacer::reserve`). The existing `tests/generations.py` checks repeated cuts, overlap pressure, cleanup, fixed deadlines and mixed versions.

## Reproduction

Run from the checkout with generated test PKI. On Linux the descriptor harness lowers only the soft limits of its test processes. Run the Python commands one at a time because they write the same fixture status files.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --locked --all-targets -- -D warnings
sh fixtures/generate.sh
cargo test --workspace --locked -- --test-threads=1
cargo build --locked -p wssmux
export WSSMUX_BIN=target/debug/wssmux
python3 -B -u tests/stream_capacity.py
python3 -B -u tests/generations.py
python3 -B -u tests/descriptors.py
python3 -B -u tests/reliability.py
(ulimit -Sn 4096 && python3 -B -u tests/backlog.py)
```

For the negative two-slot control, point WSSMUX_BIN at a separate build of bb36ba0 and use the new harness. It fails the retained-users assertion after printing zero. The initial Windows workspace suite passed 140 tests and Clippy passed with warnings denied.


## Linux validation and limits

A disposable Ubuntu 24.04.5 x86-64 guest ran both roles, the echo backend and fault proxies on loopback. With soft NOFILE 128 and two carriers, the limited server admitted 73 users and rejected eight excess users. The limited client admitted 48 and rejected eight. Held echoes, the probe and status sampling all worked at configured saturation.

With one verified relay active, the harness lowered only the server soft limit to three. The original TCP pair echoed during the fault. The new connection remained pending, the hub reported errno 24, and nine accept errors accumulated before recovery. After restoration the queued transfer and probe succeeded in the same process, the retry-count bound passed and external procfs FD count returned to or below the pre-pressure count. In a separate five-free-FD test, status reported the pause, new traffic waited and recovered with zero additional accept errors. The test samples a finite interval. It cannot rule out a leak over longer churn.

At absolute exhaustion, a TCP handshake can complete in the kernel while mapped accept is paused. Immediate application-level rejection cannot be guaranteed when the kernel refuses to allocate the accepted FD. Status is an atomically replaced file. Writing a fresh snapshot can likewise fail, leaving the last snapshot readable. Retry spacing on accept errors is 50 ms per listener, with rate-limited log entries and cumulative counters. The test did not simulate host-wide ENFILE.

### Consecutive cuts and teardown

The initial emulated Linux run retained both links through three cuts, then failed the final payload comparison. The test cancelled its pump between writing a round and consuming the response. The updated harness waits for the full round before handing the streams to the final verifier. The same slow Linux guest then completed 69 rounds and verified all eight final payloads. On the VPS the corrected test completed 137 rounds by cut three with 8/8 users intact. A separate drain expired after 60.067 s. Five overlap cycles returned to 15 server and 13 client descriptors and 12 server and eight client tasks. Shutdown checks passed with active users in two retiring generations.

The same VPS command, `python3 -B -u tests/generations.py /path/to/bb36ba0/wssmux`, exercised both mixed-role directions and baseline against itself. Each baseline-containing pair lost 8/8 on cut one and passed fresh traffic after reconnect. Both ends need the ownership changes for existing streams to survive.

### Backend queue isolation

The instrumented Linux baseline repeat used the original six batch sizes (64, 256, 512 and three batches of 1,024), 8 KiB echoes, an eight-second transfer deadline and soft NOFILE 4,096. Both trials created the asyncio echo server with backlog 100, then used a duplicate of the listening socket to call listen(100) or listen(4096). This held Python's maximum accepts per callback constant. A sampler read the backend listener's receive queue in /proc/net/tcp and guest-wide TcpExt counters in /proc/net/netstat.

| Backend listen backlog | Peak observed pending accepts | ListenOverflows delta | ListenDrops delta | Completed by deadline |
|---|---:|---:|---:|---:|
| 100 | 101 | 10,581 | 10,581 | 348 / 3,904 |
| 4,096 | 1,024 | 0 | 0 | 320 / 3,904 |

The smaller queue filled and kernel overflows disappeared with more room at the same accept batch size. The emulated guest also exhausted the transfer deadline at high concurrency with the larger queue, so this run isolates the queue mechanism but cannot reproduce the original host's throughput. Kernel counters include retransmissions and apply to the guest as a whole. They cannot assign one drop to each user reset. The original release-host figures and the instrumented VPS builds below use different build profiles and sampling conditions. No listener or admission tuning was introduced here.

### VPS replication on Linux 7.0.0-44

Both roles used x86-64 musl development builds. Each trial ran 3,904 transfers on loopback. The first pair sampled queues and kernel counters. The repeat also read application counters after two seconds for status refresh. Both used the same six batches and fixed callback size described above. The repeat overlapped an independent control-loss test on separate loopback ports. Kernel counters are host-wide. Run the diagnostic with WSSMUX_BIN set to each binary. Use --check to make any failed transfer fail the command.

| Build | Backend backlog | Resets, first / repeat | ListenOverflows, first / repeat |
|---|---:|---:|---:|
| bb36ba0 | 100 | 178 / 138 | 4,398 / 4,722 |
| Updated | 100 | 1,014 / 1,250 | 938 / 970 |
| bb36ba0 | 4,096 | 0 / 0 | 0 / 0 |
| Updated | 4,096 | 0 / 0 | 0 / 0 |

**Initial P1 observation with synchronous sampling.** In the repeat at 100 the backend queue reached 101. The updated client reported 1,250 backend failures, all classified as timeouts. Both peers reported zero FD accept errors, full admission queues, user rejections, data timeouts and reconnects. At 4,096 the updated client had zero backend failures. The Linux guest and VPS results both support an accept queue that fills faster than the backend drains it. Queue sampling itself can slow the backend event loop. Earlier release results without the sampler do not establish that the current settings tolerate this load.

The reduction in kernel overflow events did not translate into fewer lost users. The updated client's connect semaphore, start pacing and TCP connect operations share a three-second deadline. `backend_timeouts` combines these stages. The experiment cannot allocate the 1,250 timeouts among them. The follow-up below instruments these stages. Raising the backlog or extending timeouts would conceal this distinction.

The same VPS passed the Linux descriptor, reliability, generation and stream capacity regressions. Real EMFILE produced nine counted accept errors with log entries at 1, 2, 4 and 8, the existing relay continued and descriptor count recovered. Test processes used temporary files, loopback listeners and child-scoped limits.

## Follow-up with isolated queue sampling

Reading all of /proc/net/tcp synchronously every 50 ms blocked the same Python event loop that accepted backend sockets. Each sample traversed growing numbers of established and closing sockets. With this workload and a backlog of 100, a diagnostic build using the original 2,048 starts/s recorded 150 timeout events. Three were queue waits, 115 were pacing deadline rejections, 32 were TCP connect timeouts and zero were DNS timeouts. Lowering the start rate to 512 or 768 still lost five and 850 transfers respectively. Moving that full read to a worker produced zero failed transfers in each of the three separate trials at 2,048, 1,024 and 512 starts/s.

The final diagnostic uses a worker and stops scanning at the listener row. The load, 100-accept callback batch size, three-second dial budget and both kernel listen depths remain fixed. On Linux run `(ulimit -Sn 4096 && WSSMUX_BIN=target/debug/wssmux python3 -B -u tests/backlog.py --check)` from the generated fixture checkout. Allow the same test to finish both depths when evaluating a baseline. Each depth runs 3,904 transfers.

In `app/src/relay.rs`, `Pacer::wait` rechecks the absolute deadline after a scheduled wake before starting a backend dial. The regression `pacing_rejects_an_expired_dial_even_when_unlimited` checks exhausted budgets and pacing admission. `connect_target`, `connect_address` and `dial_hostname` feed separate queue, pacing, TCP and DNS timeout counters exposed by `app/src/ops.rs` alongside the existing aggregate. The counters record attempts. A fallback can succeed after another attempt times out.

The test change removes a measurement-induced stall. A real backend that stops accepting can still exhaust its queue and the shared deadline. No automatic payload retry, heartbeat change or increase to the backlog or timeout was introduced.

On the VPS the revised sampler recorded 5/3,904 resets for bb36ba0 at backlog 100 and zero at 4,096. The candidate completed all 15,616 transfers across two trials at each backlog with zero backend timeouts. Kernel overflow counts at 100 were 276 and 341. The corrected test measures the behavior of a responsive backend under burst load. The earlier blocking test still illustrates the risks of a backend stall. Linux descriptor, stream capacity and reliability checks passed again. The final Windows run passed 141 Rust tests, formatting and Clippy.
