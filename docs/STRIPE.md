# Experimental striped transfers

WAN 9 enables adaptive striping by default. The options below apply with `manual_tuning = true`. It targets large downloads over high-RTT
paths with random loss. A download can use two independent TCP congestion
windows. A missing packet on one carrier can still delay in-order delivery.
Target selection and proxy headers stay on the primary stream. WAN 9 also negotiates paired uploads.

With fast WAN adaptive pairing, a persistent backlog on the primary lane
can trigger a [single-lane comparison](WSMUX.md#fast-wan-lane-selection)
on the next download. Both peers still alternate 64 KiB runs throughout
each paired transfer.

### Optional upload and first-transfer trials

Enable `stripe_upload = true` on both peers with v2 and striping enabled. This works with `lossy_wan = true` or manual configuration. A missing upload capability on either carrier preserves download-only operation. The server counts negotiated bidirectional setups in `duplex`, a subset of `striped`. With adaptive striping, uploads have their own bounded per-source history and can trigger a trial without a large download. A clean upload half-close records the sample. An upload below 1 MiB/s qualifies only if the sender sees TCP queue pressure on the carrier and spends at least half the measured time waiting to write to it. Larger, faster uploads can still qualify through the regular bulk rule.

`stripe_first = true` on an adaptive v2 server permits an initial trial per cached source IP on the first request with companion capacity available. The server cannot know response size in advance. Even a small request can use two slots. The explicit WAN preset enables the initial trial; set `stripe_first = false` to skip it. Upload pairing is opt-in in manual mode.

## Setup

Build this revision on both ends. The v0.2.0 installer supplies an older
binary that rejects the `stripe` key. Edit existing keys without duplicating
them. For one simultaneous download use the following on both ends.

```toml
version = "2"
stripe = true
sessions = 2
```

Set `pool = 2` on the client. The four-user experiment used `sessions = 8`
on both ends and `pool = 8` on the client. Check the files with
`wssmux check --config FILE`. Remove the key before reverting to an older
binary. Leave the feature disabled for ordinary traffic until you have
measured your workload.

The server selects an idle, healthy second carrier from the same control
generation. A missing spare or unsupported peer uses ordinary forwarding.
No extra carrier is dialed specifically for a pair. The server status
counter `striped` counts paired setups after both prefixes have been sent.
A paired user consumes two client admission permits and two stream slots,
but still has a single backend TCP connection. Account for the extra
carrier sockets, per-stream credit, TLS work and idle heartbeats when
setting capacity. The server counts lanes still draining after a control
reconnect when deciding whether to pair. With only one negotiated slot left,
it uses a single lane. A missing client permit can still abort setup if
local resources change after negotiation.

## Adaptive admission

For mixed traffic leave striping disabled initially. To trial adaptive pairing
enable `stripe = true` on both peers and set `stripe_adaptive = true` on the
server. Provision at least three established, healthy carriers for a primary,
a companion and an ordinary spare. Size the pool within the existing FD,
user and receive-memory budgets. Omitting the new setting keeps the original
setup policy. Older binaries reject the new TOML key; remove it before
rollback. A current server can apply this policy to an older stripe-capable
client.

The server cannot see the response size before sending the target. Each mapped
listener remembers the last three clean download outcomes per source IP in a 256-entry least-recently-used cache. Clients sharing a proxy or NAT can share history. A new control generation or five minutes since record creation resets the predictions for new flows. Old flows keep their own records. Two consecutive large transfers (at least 512 KiB each) followed by two consecutive short transfers (at most 32 KiB each) can suppress speculative pairing one completion earlier. Both tracked directions must predict short traffic. Alternating short requests and downloads remain eligible for pairing. This heuristic cannot distinguish individual users sharing an IP. A single-lane response of at least 512 KiB lasting at least eight seconds below 1 MiB/s can trigger an early trial when the sending carrier reports TCP queue pressure. The receiver must have spent at least half the transfer waiting for carrier data and at most a quarter waiting to write to the destination. If peer feedback is unavailable, the early slow trial is unavailable.
Three consecutive sustained downloads (at least 2 MiB and 300 ms from first data to EOF, or meeting that slow-response threshold)
qualify a subsequent request for a trial. A short response can therefore pair
after a bulk streak. Histories use constant
space per listener, are local to the process, and reset on restart. The server
smooths single and paired delivery rates for completed downloads of at least
512 KiB when the destination did not spend more than a quarter of the transfer blocked on writes. With unknown rates or less than 25% observed improvement, only one
of eight eligible decisions may try a pair. With sufficient improvement up
to four of eight may pair, keeping fresh single-lane samples. With the explicit WAN preset, three measurable transfers of at least 512 KiB and 300 ms can qualify for trials, and up to seven of eight decisions can pair after the same measured gain. Existing spare-carrier and admission limits still apply. Different payload sizes, application pacing and destination read
speed can bias this comparison. For future validation, compare single and
paired samples within response-size bands on the same backend, controlling
backend pacing and client read rate before changing the online policy.
The paced loopback check in `tests/stripe.py` times a 1 MiB response from a throttled backend, an 8 MiB burst to a reader that pauses, and a 1 MiB upload from a throttled sender. Each case then checks whether the next request was paired.

Pair setup requires zero ordinary waiters and a healthy primary without
measured queue delay. The standard profile also requires at least half
the live generation idle and healthy (minimum two idle carriers including
the companion).
The standard per-pool pair cap is one per four live carriers (rounded down,
minimum one). In the explicit WAN preset, the cap is half the ready pool
after reserving one carrier, rounded down, and two healthy idle carriers
must remain available before allocating a companion. When negotiated user capacity is available the check reserves one
user slot after allocating the second lane. The assignment guard releases
the budget on completion, cancellation or failed setup. Pairing skips carriers with current TCP queue pressure. The policy rejects a
ratio of 2:1 or worse between two substantive receive-rate samples, and also checks
send rates for duplex pairing. Idle or unknown rates are inconclusive. The hub probe measures endpoint health,
not per-data-socket RTT. No new RTT probe is sent.

### Scheduling and ordering

By default admission prefers healthy carriers, then the fewest assignments.
For equal counts it prefers the carrier with fewer open downloads that have
crossed 256 KiB. Each lane counts until download EOF or cancellation, even
during idle gaps. Remaining ties keep pool order. This hint affects new
assignments only. It cannot move or accelerate an existing stream.
Set `load_aware = true` on the server to opt into the alternative ranking.
This works independently of `stripe` and `stripe_adaptive`. Only servers
using load-aware placement or adaptive pairing collect load snapshots.
The status file exposes both switches. Changing either requires a restart.
Remove both new keys before rolling back to older binaries.

Load-aware admission ranks health first, estimated drain delay second and active
assignments third. After 256 KiB of a download, each participating carrier
gets a placement penalty equivalent to four assignments until download EOF
or cancellation. The penalty applies once per carrier, even with multiple
bulk streams. It does not consume admission slots. Outbound encoded bytes awaiting writer completion and unread
inbound payload are counted separately. On the existing heartbeat, each session
samples completed TX and delivered RX bytes divided by elapsed time and smooths
each rate with the previous sample. A pending writer with no completions across
samples accumulates a stall penalty. These are service-rate and progress
estimates, not measurements of TCP congestion windows or socket RTT.

Each direction estimates drain delay from its queue rounded down to 64 KiB,
with a 1 MiB/s rate floor for cold or demand-limited sessions. The worse
direction sets the score, with sampled stall time applied to pending writes.
Delay is quantized to approximately 32 ms. For fewer than 32 entries admission
scans all eligible carriers. Larger pools also scan while assignments are fewer than pool entries; this
reuses a compact working set under light load. At higher occupancy they
rotate two probes and fall back to
the full scan if neither is eligible, healthy and free of measured delay.
This bounds the usual selection work; growth bookkeeping and fallback can
still take linear time. Static connection weights cannot track transient
pressure. Queue delay remains advisory and a guard still commits admission
under the pool mutex. Broadcast wakeups also serve drain observers; replacing
them with a single wake would require separating waiter classes.

Both admission policies use the same alternating 64 KiB cursor. Fixed runs
preserve implicit ordering with existing peers. Weighted round robin would
need both endpoints to agree on changing weights and the exact boundary at
which they apply. Independently choosing lanes by throughput or estimated
arrival would require explicit offsets, bounded reorder credit and a FIN
offset. Recovery after losing a lane would additionally require delivery
acknowledgments, a bounded replay window and duplicate suppression. Slow
or overloaded lanes can delay the paired transfer until flow control or a
timeout applies. This release adapts future admissions only.

## Wire behavior

Both authenticated endpoints must negotiate framed WebSocket, smux v2,
stream resets and `X-Backpack-Mux-Stripe: 1`. Each stream begins with
two zero bytes (an otherwise invalid empty target), a lane byte
and the same random 16-byte identifier. The low bit identifies the lane. Download-only pairs use values 0 and 1, send the target and upload on lane 0 and immediately half-close the lane 1 upload. Both carriers must agree on `X-Backpack-Mux-Stripe-Upload: 1` before using values 2 and 3. In this mode the target length and target precede the first upload run on lane 0. PROXY bytes and any early application bytes count toward its 65,536 bytes. Each direction alternates lanes independently and requires both FINs. Mixed modes are rejected.
The receiver pairs streams within a single control generation before
validating the target and dialing once. The existing 15-second target
deadline includes pairing.

The download alternates 65,536-byte runs, starting on lane 0. Each read is
bounded by the remaining run length. Short responses can flow immediately.
Both download halves must close cleanly. With [negotiated carrier recovery](RESUME.md),
either lane can resume independently on the same logical carrier. If recovery is
unavailable or fails, losing either carrier ends the paired transfer.

## Results

| Build | RTT | Loss | Users | Baseline Mbps | Striped Mbps | Change | 95% interval |
|---|---:|---:|---:|---:|---:|---:|---:|
| bdc6bc4 | 20 ms | 0% | 4 | 1235.0071 | 1518.9646 | +22.99% | [+4.35%, +43.72%] |
| bdc6bc4 | 160 ms | 3% | 1 | 0.6169 | 1.1169 | +81.06% | [+69.34%, +92.61%] |
| bdc6bc4 | 160 ms | 5% | 1 | 0.3963 | 0.6863 | +73.17% | [+60.57%, +86.15%] |
| 0190526 | 20 ms | 0% | 4 | 969.7075 | 1245.2237 | +28.41% | [-2.69%, +65.77%] |
| 0190526 | 160 ms | 3% | 1 | 0.5995 | 1.0981 | +83.17% | [+68.52%, +99.84%] |
| 0190526 | 160 ms | 5% | 1 | 0.4024 | 0.7180 | +78.42% | [+66.34%, +91.05%] |
| 0190526 | 160 ms | 3% | 4 | 2.0521 | 3.6687 | +78.78% | [+69.28%, +87.83%] |
| 0190526 | 160 ms | 5% | 4 | 1.4263 | 2.4943 | +74.88% | [+64.44%, +84.30%] |
| efdd229 | 20 ms | 0% | 4 | 1117.6891 | 1550.0208 | +38.68% | [-0.10%, +93.45%] |
| efdd229 | 160 ms | 3% | 1 | 0.6181 | 1.1648 | +88.46% | [+67.18%, +115.58%] |
| efdd229 | 160 ms | 5% | 1 | 0.4092 | 0.6927 | +69.29% | [+54.29%, +83.72%] |
| efdd229 | 160 ms | 3% | 4 | 2.0196 | 3.5324 | +74.91% | [+66.52%, +82.55%] |
| efdd229 | 160 ms | 5% | 4 | 1.4381 | 2.2360 | +55.49% | [+45.85%, +64.41%] |

Each row compares a release build of 9907fde with a release build of the
listed revision on the same GitHub runner. Both builds started with the same
number of established carriers (two per user), and only the candidate used
striping. This is a different capacity setting from the earlier pool-one
tests. The 20 ms case used four users and 32 MiB each. Each 160 ms case
used 1 MiB per user and independent random loss in both directions. Each
scenario had 12 trials per build. The clean runs alternated build order
serially with four measured batches per trial. Loss trials ran concurrently
in separate namespaces with three measured batches per trial. Every batch
checked data and EOF. We excluded one warm-up per trial. Mbps is total
verified bits divided by summed wall time. Intervals use 10,000 bootstrap
resamples of matched trials. They omit systematic runner effects.

- [First trial](https://github.com/dr-hoseyn/WSSMux/actions/runs/50682542970)
  used bdc6bc4 and seeds 81–92. [CSV](../results/stripe-first.csv).
- [Expanded repeat](https://github.com/dr-hoseyn/WSSMux/actions/runs/50682884964)
  used 0190526 and seeds 81–92, adding four-user loss trials and a
  paired setup counter. [CSV](../results/stripe-repeat.csv).
- [Independent seeds](https://github.com/dr-hoseyn/WSSMux/actions/runs/50683277265)
  used efdd229 and seeds 93–104 after cancellation and deadline changes.
  [CSV](../results/stripe-final.csv).

All lossy cases improved in both expanded runs. The clean four-user
point estimate improved in all three runs, but two intervals included
zero. Treat clean-link gains as uncertain. The server recorded 720 of
720 paired setups in the expanded repeat and 714 of 720 with independent
seeds, including warm-ups. The latter counted 46 of 48 solo and 188 of
192 four-user setups at 5% loss. All transfers are included in the rates.
The CSV repeats trial-wide counts on each row. Empty counts mean the
counter was unavailable or the feature was disabled.

These measurements cover simulated downloads. They do not measure upload
speed, bandwidth sharing with unrelated TCP flows, or a live international
route. To reproduce the final comparison from this branch, run

```sh
gh workflow run wan.yml --ref codex/striped-wan -f baseline="$(git rev-parse 9907fde)" -f stripe=true -f first_seed=93
gh run download RUN_ID -p 'trials-*' -D logs
python3 tests/paired.py logs rates.csv
```
