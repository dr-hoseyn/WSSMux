# Stage 1 reliability audit — WSSMux

> Historical baseline at bb36ba0. See the [follow-up validation](STAGE1_TEST_RESULTS.md#follow-up-validation) for the fixes in PR #8.

**Decision — hold production sign-off.** A control-only disconnect reset all eight live users. A third stream on a carrier with a two-slot receiving peer reset both existing users. A forced loss of descriptor headroom stalled an already connected user until headroom returned. These are separate failure modes with different remedies.

Reviewed dr-hoseyn/WSSMux main at `bb36ba0b17e7fbf9f280bc0849988179d56fca38`, 21 December 2026. The starting directory was empty, so this audit uses a fresh checkout. Scope covered the 145-file inventory, all six Rust crates, runtime paths, configuration, service template, fixtures, CI and relevant tests. Static review focused on live code. Historical measurements, optional variant patches and deployment scripts received inventory or targeted review. See [measurements and limitations](STAGE1_TEST_RESULTS.md). This stage changed documentation only. The first two failures involve session ownership and peer compatibility. Correcting them safely requires dedicated regression coverage.

## Stage 1.1 disposition against bb36ba0

**Initial VPS result with a blocking sampler.** At fixed asyncio accept batch size and backend backlog 100, the updated development build lost 1,014 and 1,250 transfers out of 3,904 in two runs. The baseline lost 178 and 138. All four trials at 4,096 succeeded. The updated client classified all 1,250 repeat failures as backend timeouts. The counter combines permit wait, start pacing and connect deadlines. A full procfs scan was blocking the accept loop. Sampling in a worker removed the observed regression in two repeats at each backlog. A genuinely stalled backend can still exceed the dial budget.

A fresh baseline build reconfirmed both control-only teardown and the third-user failure. The later checkout preserved all eight original users through three control cuts and isolated the excess TCP user on a two-slot receiver. Mixed peers still lose established users when the older role retires the epoch. A forced Linux EMFILE now has separate tests for an already-relaying user and a new connection waiting in the kernel queue. Missing FD measurements preserve the current admission gate. Fresh status publication and immediate rejection both require kernel resources at hard exhaustion.

The silent-path measurement mainly reflects the negotiated 12-second liveness deadline. The backlog A/B also changed the original asyncio accept batch size. A follow-up held the batch size constant and sampled the backend queue and Linux listen overflows. [Measurements and implementation](STAGE1_1_FIX_REPORT.md)

## How traffic and resources move

1. **Startup and ingress.** `app/src/main.rs::main` parses settings, builds the Tokio runtime, detects FD capacity and creates one shared user semaphore. The engine provides budgets, deadlines and cancellation primitives. The executable uses `transport/src/lib.rs::runtime` and the smux wire drivers. `app/src/server.rs::serve` binds a hub and mapped TCP listeners. `Listener::bind` requests backlog 4096. Each `listen` loop multiplexes child completion and accept. Accepted sockets get TCP_NODELAY. **The OS accepts before the application tries the user or pending-carrier permit.** Excess managed users get zero linger on drop. A task owns each successful permit.
2. **Control and carriers.** The physical client calls `client::generation → dial → dial_peer` across configured IPs with a shared deadline. Verified TLS, optional pinning and the authenticated HTTP WebSocket upgrade lead to /channel, /probe or /tunnel/<nonce>. Server `incoming` covers TLS and admission with a 15 s scope. Control replacement creates an epoch with a bounded request channel and session semaphore. Data admission checks epoch ownership before and after upgrade. The hub permit covers the connection lifetime. A data session owns reader, writer and optional heartbeat tasks. Negotiated fast control and data heartbeat intervals are 3 and 4 s with 12 s bounds. Older peers use longer timings.
3. **Scheduling.** `Pool::acquire` filters by epoch and per-carrier assignments, prefers responsive links then lower load, and can wait up to 1.5 s for a spare. Demand expires after 1 s. The shared wait queue allows at most min(effective users, 128). `forward` gives acquisition and opening a 12 s deadline, then allows 3 s for the prelude. Only pre-prelude failures retry. Assignment drop decrements load. Idle retirement checks every 5 s after 60 s unassigned and respects the negotiated floor.
4. **Streams and buffers.** The physical server opens smux streams as logical client. The peer accepts as logical server, acquires a user slot, reads a bounded target under 15 s, checks the allowlist and dials the backend. Alternative destinations share a deadline. Hostnames can race address families. `relay::bridge` polls both directions, loops over partial TCP writes and propagates EOF independently. Relay grants allow eight 128 KiB and 1,024 32 KiB buffers plus 2 KiB fallback per active demand. Drop returns a lease and may cache one vector per tier per thread. `smux/src/wire.rs::capacity` gates receive progress using per-session credit. The incoming queue caps at 1,024. `Hub::reset/reap` return payload credit and retire slots. WebSocket framing and protocol flow control sit below the relay.
5. **Failure and shutdown.** `Core::fail` detaches slots, clears queues and caches, wakes waiters and signals stop. `Session::shutdown` joins drivers. Stream drop resets unfinished state. The client shares a 250–2,000 ms data failure gate per epoch and retries control at 400 ms up to 10 s. Health probes influence new dials. `app/src/ops.rs::serve` closes user admission and waits up to 5 s before requesting stop. `main.rs::finish` gives each task set up to 5 s before abort. An active user saw reset after 5.059 s despite a clean server exit. The unit sets TimeoutStopSec=25.

## Ranked findings

### C1 · CRITICAL · A lost control socket ends healthy data sessions — reproduced

**Location and cause.** `app/src/server.rs::incoming` (239–357), `forward` (359), `app/src/client.rs::generation` (200) and `data` (125). Both sides bind carrier lifetime to the control epoch. Ending or superseding control requests stop, interrupts relays and shuts down old sessions.

**Reproduce and impact.** Proxy one control and two data links. Verify eight active echo streams. Close only the first control link. All eight reset within 3 ms, both old data links disappeared and a new echo succeeded after 430 ms. A brief control interruption can terminate an entire tunnel's established traffic.

**Fix and validation.** Separate eligibility for new assignments from established relay lifetime. Design bounded draining for authenticated old links with explicit limits on overlapping generations and immediate termination on explicit shutdown or revocation. Test both peers, replacement races, stale admissions, old-peer fallback, FD bounds and uninterrupted byte sequences across control-only loss. Never replay payload.

### C2 · CRITICAL · Stream capacity mismatch tears down the whole carrier — reproduced

**Location and cause.** `app/src/main.rs::App::start` (87) sets local max_streams to max(limit, per). `smux/src/lib.rs::Hub::register` (294) returns Capacity before application admission. `smux/src/wire.rs::incoming` (262) propagates it through `receive` (281) to `drive` (59), which calls `Core::fail` (411 in lib.rs). The normal `client::data` stream rejection runs too late.

**Reproduce and impact.** One carrier, server per=1024, client limit=2 and per=2. Hold two verified echoes and open a third. All three reset. Keeping limit=2 and changing only client per to 1024 preserved both original echoes and rejected just the third. A rolling configuration mismatch can cause repeated carrier outages.

**Fix and validation.** Check paired settings so server per fits receiving slot capacity. Design bounded refusal for excess incoming SYNs using existing negotiated reset semantics, consuming subsequent frames safely. Validate FIN-only peers separately. Add a two-slot integration regression checking both original echoes, slot and credit recovery, carrier identity and bounded refusal state under repeated overflow.

### C3 · CRITICAL · Real FD exhaustion stalls ingress and status — reproduced under forced limit change

**Location and cause.** `app/src/descriptors.rs::Budget::detect/plan` (28, 61), `app/src/server.rs::listen` (437), `app/src/ops.rs::publish` (153). Linux startup deducts open FDs, 16 auxiliary descriptors and session capacity. Server reserves two per listener and 4–64 extra hub slots. Client reserves control, probes and two sockets per user. Missing numeric limits fall back to configured admission. After startup, budgets are fixed. Accept errno 23/24 triggers logging at powers of two and a 50 ms retry. Publishing needs another FD.

**Reproduce and impact.** Lower only the running test server's soft limit to 3. TCP connect completed, the 1 s echo deadline expired, status publication failed and 50 accept errors accumulated. Response returned 31 ms after restoring the limit. Persistent pressure can leave both listeners unable to drain queues. TCP handshake timeout under a filled backlog remains unverified. Ordinary saturation preserved existing users and probe capacity.

**Fix and validation.** Track current headroom and snapshot age outside relay workers. Add a shared low-watermark gate with hysteresis before accepting additional user work, preserving hub headroom and explicit fast rejection where possible. Avoid reserving one user permit on every idle listener. Evaluate a reserved FD for bounded accept-and-close on EMFILE. Keep ENFILE handling separate. Test live limit changes, stable-limit overload, many maps, stale telemetry and recovery with existing traffic.

### H1 · HIGH · Half-closed users can occupy all admission slots — reproduced

**Location and cause.** `app/src/settings.rs::Config::parse` (320), `app/src/relay.rs::bridge` (419). Default half=0 leaves the surviving direction waiting indefinitely. Carrier heartbeats cannot establish individual application progress.

**Reproduce and impact.** Hold four backend responses after receiving FIN with limit=4. The fifth connection reset until the backend released the four. Legitimate slow protocols and stalled backends share this capacity.

**Fix and validation.** Select an explicit half-close inactivity budget per workload using the existing option. Count half-closed occupancy and expiry. Test stalled replies, slow progressing replies and valid long silence before changing defaults.

### H2 · HIGH · Backend overload causes resets invisible to admission counters — reproduced

**Location and cause.** `app/src/relay.rs::backend/dial_backend` (69, 157), `app/src/client.rs::data` (125), `app/src/ops.rs::Metrics::snapshot` (41). Numeric dials have a 3 s cap. Backend errors terminate the stream and detailed handling is diagnostics-only. The ordinary counters omit backend outcome. With the echo listener backlog at 100, 1,052 of 3,904 transfers reset. At 4,096 all succeeded. The comparison implicates backend acceptance pressure. Per-reset errno was unavailable.

**Impact, fix and validation.** Operators can see zero admission failures through substantial application loss. Add bounded counters for dial timeout, refusal, resolver failure and relay I/O stage. Repeat the backlog comparison with backend accept latency and kernel queue counters. Verify healthy streams survive and avoid replay or automatic timeout inflation.

### M1 · MEDIUM · Receive budgets multiply across carriers — static risk

**Location and cause.** `app/src/settings.rs::Config::parse` (264), `app/src/main.rs::App::start`, `smux/src/lib.rs::Session::attach` (469), `app/src/ops.rs::Metrics::snapshot`. Each carrier has its own receive bucket. Status omits Session::status().buffered. Four default carriers permit nominal 128 MiB of payload credit. At 1,024 carriers with default receive the product reaches 32 GiB before other allocations. Actual residency depends on traffic, windows and users.

**Reproduce, impact and fix.** Run slow consumers across carriers under a bounded memory budget. Payload retention could outrun process memory. Surface total charged bytes and high-water marks, validate deployment sizing and test bounded global backpressure with independent stream progress. RSS stayed elevated after idle in one sample. Long-term leakage remains unverified.

### M2 · MEDIUM · Retry timing can synchronize after outages — static risk

**Location and cause.** `app/src/client.rs::Retry::reserve/failed` (110), `data`, `generation` and `connect` (264). Each generation launches its floor before observing failure. Control retries are deterministic. A successful data upgrade clears backoff even if the session dies immediately.

**Reproduce and impact.** Simultaneously restore many clients or repeatedly drop just-upgraded data carriers. Synchronized handshakes can spike CPU and FD consumption. Single-client refusal testing recorded five attempts in 4.2 s. Fleet behavior is unverified.

**Fix and validation.** Bound concurrent setup separately from steady carrier count, jitter retries and evaluate a stability threshold for clearing failures. Measure attempts per second and time to first working echo with mixed healthy and failed routes.

### L1 · LOW · Generated test CA breaks strict verification — reproduced

**Location and cause.** `fixtures/generate.sh` top-level root generation (7) omits CA keyUsage. `tests/admission_recovery.py::run/tls` (29, 130) masks the verification detail behind an exception name. Python 3.14 failed at line 181 after release.

**Impact, fix and validation.** This blocks the admission regression on the lab image. Add critical keyCertSign,cRLSign to the fixture root and retain diagnostic cause on assertion failure. Repeat on supported Python versions. A temporary corrected CA passed the complete script with verification enabled.

## Stage 2 order

1. Gate rollout on C2 paired-capacity checks and a permanent control-loss regression for C1. Implement bounded stream rejection and review control drain semantics against both protocol versions.
2. Address C3 headroom and telemetry, then H1 occupancy and H2 backend outcomes. Require retained good connections, bounded queues and measured recovery under each failure.
3. Instrument M1 aggregate payload and tasks, test M2 correlated recovery, and fix L1 before expanding CI. Repeat the short matrix before any longer performance work.

No persistent TCP, WebSocket, stream or task leak was established in this window. External FD counts and application snapshots cannot exclude detached tasks, allocator retention or leaks under longer churn.

## PR #8 implementation notes

- **C1 and C2.** Admission moves to the current epoch immediately. Healthy assigned sessions can drain for up to 60 seconds. Current and retiring generations share a hard limit of sessions + min(sessions, 8) data carriers per peer. Both peers need the change to retain established streams. The smux reader queues one bounded refusal using existing FIN or reset semantics and consumes rejected payloads without allocating a stream.
- **C3.** A Linux monitor polls headroom every 250 ms, pauses mapped accept below eight free FDs and resumes at twelve. Hub and status operations still need kernel resources. [Live limits and caveats](DESCRIPTORS.md)
- **H1 and H2.** The default half-close inactivity budget is 300 seconds with explicit zero available. The client bounds concurrent setups at 64 and paces starts at 2,048/s by default. These shared settings can queue unrelated mappings. Set backend_rate=0 to disable pacing. Counts distinguish overall backend failures, refused attempts, timeouts, DNS errors and relay failures.
- **M1, M2 and L1.** A 512 MiB default nominal receive budget accounts for drain overlap. Status exposes sampled credit and effective windows. Data setup concurrency is eight, retries are jittered, and a stability interval protects against rapid flaps. The generated test CA now declares signing key usage.

See [follow-up validation](STAGE1_TEST_RESULTS.md#follow-up-validation) for measured outcomes, tradeoffs and remaining coverage.

## Stage 1.2 follow-up to C1

**CRITICAL — cancellation on a second control loss.** At de3676e, `app/src/client.rs::generation` replaced the sole previous JoinSet. Its destructor aborted all unfinished carrier tasks. With two data carriers and eight verified users, cutting control twice within 60 seconds lost all eight after the second cut. No data socket needed to fail. This could interrupt every long-lived connection during a control flap.

**Ownership and cleanup.** In `app/src/client.rs`, `connect` now owns one Carriers supervisor through shutdown. Its JoinSet spans generations. Only current task IDs count towards the refill target. Reaping runs during control dial, retry sleep and pool service, including failed tasks. The set is capped at the carrier limit plus the current session ceiling, including pending and completed tasks. Each generation has its own Retry and stripe pairing state. Retirement stops pending work and new stream acceptance. In `app/src/main.rs`, Generation sets one absolute deadline before broadcasting cancellation. Each carrier waits for idle, carrier failure, shutdown or that deadline. The last owner releases the generation. The registry holds weak references and prunes dead sessions on registration.

**Server admission.** In `app/src/server.rs`, incoming replaces or clears the current Epoch under the pool lock. Old control cleanup checks identity before clearing the current peer. Data upgrades check identity again before publication. Pool acquisition and companion selection filter by epoch. Forward checks ownership before the prelude and never retries a started prelude. Each Assignment releases its own carrier and epoch counts on drop and wakes idle waiters. The listener still owns and joins connection tasks.

**Pressure.** Per-epoch capacity sits inside the global carrier semaphore. Setup, live traffic and drain share the same permit until the owner exits. Client data setup waits 250 ms for natural release before checking pressure, keeping its semaphore queue position. A full server also allows 250 ms for an in-flight close before rejecting the upgrade and making room for a retry. Epoch and hub permits bound these waiters. App::make_room serializes selection with registration and requires a full set of live retiring sessions. It chooses minimum active stream count, then earliest retirement deadline, then registration order. A closing session, a setup holding a slot or a current path prevents another local forced retirement. One displaced carrier can cost multiple streams. The policy protects the first replacement path, with no promise of immediately filling the pool. User admission, FD headroom checks, receive credit and the eight-way client setup gate remain shared.

**Compatibility.** `websocket/src/upgrade.rs` continues negotiating optional secure control capacity and heartbeat fields. Neither indicates retirement support. Retirement is local ownership behavior and adds no protocol field. See [Stage 1.2 checks](STAGE1_TEST_RESULTS.md#stage-12-multi-generation-retirement) for mixed releases and residual risks.
