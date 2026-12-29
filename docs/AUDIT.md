# Phase 1 - extraction audit

This historical audit predates the optional [WSMux transport](WSMUX.md).

[BackPack 76fa9611](https://github.com/dr-hoseyn/BackPack/tree/76fa9611fe4fedd8b5ce4f5575cb9008f9440ba9/experimental/wssmux), AGPLv3. See [blob inventory](inventory.tsv) and [history](history.txt). Source review, not a proof of correctness. A preliminary standalone snapshot preceded the expanded specification. No changes to upstream.

## Dependency and capability map

|Source|Existing responsibility|Extraction decision and risk|
|---|---|---|
|protocol|smux header, flow windows, negotiation, ID exhaustion|Retain byte-for-byte, test Go vectors and boundaries.|
|engine depends on protocol|Tokio runtime, deadlines, cancellation, buffer leases, ownership and diagnostics|Retain. Test cancellation, retention, capacity, shutdown.|
|transport depends on engine|TCP, socket policy, rustls, signature checks and exact leaf verifier|Retain. Pin constructor trusts a previously authenticated leaf. Never supply an untrusted first connection to it.|
|websocket uses transport and protocol|HTTP upgrade, bidirectional token proof bound to TLS exporter, frame masking, admission, reset and keepalive negotiation|Preserve wire. Require WSS with proof. Exclude plain WS, legacy raw and simple mode.|
|smux uses all four libraries|v1/v2 framing, scheduling, receive credit, bounded queues, batching, idle reclamation|Retain. Test short writes, concurrent payloads, stalls, EOF and memory.|
|app/server.rs|one control generation, carrier admission, capacity demand, spare requests, limits and retirement|Retain ownership checks. Replacement control supersedes the old one. Multiple independent clients cannot share one listener.|
|app/client.rs, control.rs|control and data dial, keepalive, floor, carrier replacement and reconnect|Add ordered routes and health steering. Keep old 100s client deadline for unnegotiated heartbeat.|
|app/relay.rs|reverse TCP, v2 PROXY, target alternatives, dual-stack DNS race, dynamic buffers, FIN and reset|Require allowed destinations. Backend fallback differs from hub backup.|
|app/datagram.rs|worker UDP relay using supervised target prefix|No matching standalone server UDP ingress. Omit to avoid bypassing TCP target policy.|
|app/settings.rs, main.rs|W7 environment, private length-prefixed supervisor fields, admin stdin, diagnostics, profiling|Replace supervisor path with typed TOML, CLI, local status and signals. No credential arguments.|
|cmd/wssmux.go, config, cmd/cmd.go|Go validates and translates settings, generates/loads keys, probes and passes pins, selects engine, spawns/restarts, drains, reloads and exports worker status|One Rust process per tunnel. Explicit certificate and trust anchor replace implicit enrollment. Native reconnect and shutdown, systemd for process crash. No automatic fallback to Go.|
|internal/utils/network/healthscore.go and client transports|authenticated timing, five-sample scoring, reachability, threshold and hysteresis|Implement bounded history, timed authenticated /probe, atomic preference for new carriers only. Loss represents failed upgrades.|
|interop, variants, results, fixtures, examples, BENCHMARKS.md|Go oracle, mixed-language lab, historical variants, measured datasets|Keep data, methodology, Rust harnesses and vectors. Generate ephemeral PKI locally. Run stock Rust separately. Go oracle and integrated packaging tests remain upstream.|
|docs/architecture.md and launcher management|systemd per tunnel, service selection, management sockets, dashboards, updates and fleet|Keep isolation and native status. Exclude unrelated transports, L3, direct, fleet, bot and panel.|

## History and risks

Starting at 6a020da2 (standalone) and 270ae82f (embedded), retain c7322364 control heartbeat, d856af8c retirement, a89f9556 masking, ee3c0bf4 incomplete response handling, 3020abf3 lazy buffers, 7621817f pool release, 404bc3c5 data heartbeat, 67af4509 carrier steering, 9fe30107 dual-stack backends, 4984395e reset, 4ec40714 prelude batching and 37e674f4 per-socket BBR. Review 11284b71 before wildcard or system-root migration.

[PR 324](https://github.com/dr-hoseyn/BackPack/pull/324) at 16180a6a rotates hubs in Go on failed probe or worker exit. [PR 325](https://github.com/dr-hoseyn/BackPack/pull/325) at 17c3acfb builds on 324. Its private pipe publishes verified pins and a preferred index. Port the shared data dial deadline and consistent route selection. Exclude round robin. Never move an established TCP stream. Control failure tears down its generation. All backup paths must terminate on the same logical hub. Old peers without /probe need simple failover.

## Ordered implementation gates

1. Freeze inventory and provenance, retain upstream license. Record fixture changes.
2. Extract six crates, run Linux tests, generate temporary certificates, preserve examples and benchmark data. First preliminary CI failed before compilation because the shell fixture contained CRLF.
3. Replace Go settings, lifecycle, authentication provisioning and metrics. Validate permissions, invalid settings, signals and client/server echo.
4. Test ordered backup, failed control and data, mixed IP families and hysteresis. Verify small score changes leave carriers in place and sustained degradation moves resumable WSMux traffic with live echo progress.
5. Benchmark identical workloads against the pinned standalone Rust binary and report limitations. No tuning on assumed gains.
6. Gate migration on mixed-version interop, failure tests, soak, resource limits and a deployment-specific review. No live cutover in this project.
