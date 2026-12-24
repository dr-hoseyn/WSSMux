# Protocol compatibility

Baseline is dr-hoseyn/BackPack at 76fa9611fe4fedd8b5ce4f5575cb9008f9440ba9. At initial extraction all 22 library source files matched after newline normalization. The relay optimization changes smux/src/lib.rs to acquire and return scratch buffers on demand, and transport/src/lib.rs to configure backlog and worker scheduling. The protocol and engine sources, smux wire driver and TLS implementation remain unchanged. Application changes leave their encoders, parsers, scheduling, allocator policies in default builds and frame formats in place.

## Preserved

* TCP reverse forwarding, optional PROXY v2, concurrent logical streams, backend alternatives, dynamic buffers, compact first payload, FIN/half-close, negotiated reset, admission and idle pool retirement.
* HTTP/1.1 WebSocket paths /channel, /tunnel/<nonce> and /probe. TLS 1.2 and 1.3, the original exporter-bound token exchange, masking, negotiated smux v1/v2 and existing BackPack headers.
* Managed heartbeat, reset, stream setup and capacity hints are offered. Absent peer negotiation uses the existing older behaviors, including FIN instead of reset. Keepalive expiry can terminate streams. Linux BBR stays conditional per data socket by default. [Explicit local selection](WAN.md#carrier-congestion-control) requires an updated binary only on the configured peer.
* Stock standalone Rust in each role is exercised against the new opposite role using a shared CA and token. See [measurements](VALIDATION.md). The retained Go reference TSV tests verify frames without a Go build.

## Intentional boundaries

The default remains framed authenticated WSS. [WSMux](WSMUX.md) requires explicit configuration and two supporting peers. The service does not start simple TLS, legacy raw, other engines, UDP, load balancing, a fallback transport chain, fleet or management APIs. The original CLI, TOML schema, W7 variables, supervisor secret pipe, admin commands and automatic Go engine selection are not accepted. The upstream Rust UDP helper depended on supervised target selection and has no corresponding standalone server ingress.

Hub addresses are IP literals with optional individual ports. A single shared name, trust store, optional leaf pin and token define the logical server. Per-route SNI, DNS hubs, interface binding, upstream proxies, transparent TCP, MPTCP and custom network marks are outside this build. Backend hostnames still resolve. Explicit CA provisioning replaces the Go authenticated enrollment and system store augmentation. A BackPack-generated ephemeral certificate without a usable trust chain must be replaced or securely provisioned before pairing. Do not copy the worker's pin constructor into an unauthenticated first-contact workflow.

The lab tests a pinned original Rust binary, not a customer's running deployment or all historic releases. Validate real peers in staging, including any front proxy, actual certificates, non-default mux versions, reset semantics, large transfers and idle limits, before switching production traffic.
