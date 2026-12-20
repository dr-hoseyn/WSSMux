# Download throughput

## Retest with warm connections

With two or three ready carriers and fast setup, the server now assigns
a second user to each carrier before requesting another spare. Four
concurrent users can share two established TCP connections. A fifth can
trigger expansion when both hold two users. Slow setups keep the earlier
parallel growth policy. Capacity limits and idle retirement still apply.
The regression test is `fast_pair_stays_warm_until_each_has_two_users`.

| RTT, loss, users | Batches per build | Reference Mbps | Prior PR Mbps | Updated Mbps | vs reference | vs prior PR |
|---|---:|---:|---:|---:|---:|---:|
| 20 ms, 0%, 4 with concurrent WAN tests | 24 | 543.944 | 705.998 | 557.663 | +2.52% | -21.01% |
| 160 ms, 3%, 1 | 54 | 0.62682 | 0.61703 | 0.59648 | -4.84% | -3.33% |
| 160 ms, 5%, 1 | 54 | 0.42263 | 0.41431 | 0.42093 | -0.40% | +1.60% |
| 20 ms, 0%, 4 without concurrent WAN tests | 48 | � | 584.663 | 619.813 | � | +6.01% |

[Raw trials](../results/speed-retest.csv) include warm-ups. Run
`python3 tests/speed_retest.py` from the repository root to verify the
trial matrix and recompute the rates and intervals. The reference (`ref`)
is [6dda748](https://github.com/dr-hoseyn/WSSMux/actions/runs/50662822737).
The prior PR (`old`, 9907fde) and updated code (`final`, 89b7ff2) were
[built together](https://github.com/dr-hoseyn/WSSMux/actions/runs/50665736497).
The method and commands below apply, including loss in both directions.

The 20 ms trials ran serially with seeds 43–48. The 160 ms trials ran
concurrently in two groups of nine seeds (51–59 and 60–68) on the same
host, overlapping the 20 ms tests. The starting version rotated across
seeds. Each loss setting has 18 trials per build and three measured
downloads per trial. Each clean trial has four measured batches.
Intervals are approximate 95% bootstrap ranges for relative rate changes,
resampling matched seeds with replacement 10,000 times and keeping whole
trials together. They cannot account for shared host load. A common seed
does not guarantee identical packet drops.

The last row is a separate follow-up with 12 paired trials (seeds
69�80), alternating which build ran first, without other benchmark
traffic. Against the prior PR the 20 ms intervals were [-35.29%, +1.96%]
with concurrent tests and [-11.61%, +28.24%] without them. Pooling
both workloads gives 597.612 vs 620.192 Mbps (-3.64%). All 72 updated
four-user snapshots showed two carriers. The prior PR reached four in
36 snapshots. The lower socket count is repeatable here. A throughput
gain is uncertain.

The policy does not accelerate a lone stream on one TCP connection.
At 3% and 5% the intervals vs the reference were [-10.23%, +0.81%]
and [-5.57%, +5.04%]. The point estimates remain below the reference.
The single-user regression is unresolved.

### Discarded ACK experiment

In a separate [build comparison](https://github.com/dr-hoseyn/WSSMux/actions/runs/50665180855),
aefe317 combined the new scheduling rule with Linux TCP_QUICKACK on
short reads. At 160 ms with one user, throughput fell from 0.6066 to
0.5959 Mbps at 3% loss and from 0.4256 to 0.4060 at 5% relative to
9907fde (54 measured downloads per build per loss rate). We removed the
ACK change before the final test.

## Earlier comparison


[Release pair](https://github.com/dr-hoseyn/WSSMux/actions/runs/50663486856)
compares the previous PR revision 6dda748 with abba7e3. These runs predate the separate descriptor admission guard. See [measurements](../results/speed.csv).

## Changes

- At the default secure frame setting, the relay now reads up to 32,752
  bytes or four times that amount. Four full smux payloads plus their headers
  and the WebSocket header fit the existing 128 KiB write buffer. A full
  128 KiB application read previously created a fifth 64-byte payload.
- When a fragmented smux payload has at least 16 KiB left, the reader can
  fill its destination directly. Short tails retain read-ahead. Interleaved
  WebSocket control frames are handled separately.
- When an active carrier took at least 80 ms to complete TLS and
  authenticated WebSocket admission, a burst can request more than one
  spare while the first request is outstanding. This time includes local
  scheduling and peer delays. It is a heuristic, not an RTT measurement.
  Faster setups continue requesting one spare at a time. The initial burst
  targets up to four carriers including those already connected. Peers must negotiate
  heartbeat and idle retirement. The existing session ceiling, retry cooldown
  and later expansion policy still apply. The opening users stay on their
  original carriers. Subsequent requests can use the spares. A burst can
  now cost more parallel handshakes, sockets and memory.

## Method

One Linux VPS ran both endpoints in an isolated network namespace per trial
with CUBIC, smux v2, two workers per endpoint, client pool 1, session limit
4 and the default frame setting. No BBR or host network changes. Each batch
opens fresh application connections, downloads in parallel, verifies every
byte and checks EOF. The rate is total verified application bits divided
by summed wall time of measured batches, in decimal Mbps. Each batch
ends when its slowest user finishes. The rate includes setup of application
streams and excludes the initial 512 KiB per user warm-up and 1.5 s pause.
The CSV retains these warm-ups as batch 0. Carrier counts are periodic
status snapshots. The last column repeats the whole trial's netem drops,
including setup and warm-up. N is the number of measured batches per build.

| Added RTT ms | Target loss each way | Users | MiB each | N | Before Mbps | After Mbps | Change |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 0% | 1 | 32 | 16 | 1081.652 | 1050.898 | -2.8% |
| 0 | 0% | 4 | 32 | 16 | 2255.940 | 2300.553 | +2.0% |
| 20 | 0% | 1 | 32 | 16 | 580.419 | 587.785 | +1.3% |
| 20 | 0% | 4 | 32 | 16 | 618.586 | 560.982 | -9.3% |
| 160 | 0% | 1 | 1 | 9 | 17.487 | 16.911 | -3.3% |
| 160 | 0% | 1 | 16 | 16 | 112.810 | 114.203 | +1.2% |
| 160 | 0% | 4 | 1 | 9 | 26.194 | 43.164 | +64.8% |
| 160 | 1% | 1 | 1 | 27 | 1.623 | 1.667 | +2.7% |
| 160 | 1% | 4 | 1 | 9 | 2.812 | 4.412 | +56.9% |
| 160 | 3% | 1 | 1 | 27 | 0.612 | 0.576 | -5.8% |
| 160 | 3% | 4 | 1 | 9 | 1.397 | 2.020 | +44.7% |
| 160 | 5% | 1 | 1 | 27 | 0.408 | 0.392 | -3.8% |
| 160 | 5% | 4 | 1 | 9 | 0.885 | 1.424 | +60.9% |

Four-user throughput rose at 160 ms across the tested loss settings.
For four users the new snapshots showed four carriers in all 36 measured
160 ms batches. The earlier build grew from two to four. This benefits
subsequent batches. The first burst cannot migrate once streams are open.
Single-user transfers at 3% and 5% loss slowed by 5.8% and 3.8%.

The [initial experiment](../results/speed-initial.csv) used 7835c08 without
the setup-time condition. At 20 ms with four users its aggregate rate fell
30.9% relative to its paired baseline. The repeat with the condition
still measured a 9.3% decline. Baselines varied between runs, so these
measurements do not isolate the effect of the condition.

## Reproduce

Use the [WAN lab prerequisites](WAN.md#reproduce). The arguments are the
executable, one-way delay in milliseconds, loss percentage, seed, users,
512 KiB blocks per user and measured batches. For example, run each build with

```sh
sudo bash tests/speed.sh /path/to/binary 10 0 43 4 64 4
sudo bash tests/speed.sh /path/to/binary 80 3 43 4 2 3
```

Zero delay and zero loss use plain loopback. Shaped trials set MTU 1500
and disable segmentation and receive offload on the private loopback.
Only the hub port gets delay and loss. For 0 and 20 ms RTT the lab used
seeds 43–46 with the two versions alternating first place. For 160 ms
and 1 MiB it used seeds 43–45, with 51–56 added for single-user loss
trials. The 16 MiB test used seeds 47–50. The 160 ms trials ran in
parallel, with independent fixture directories. Initial baseline runs
started first. Runs shared a host, and TCP timing and observed drops
varied even with the same seed. These are short transfer benchmarks,
not a real Iran–Germany route or an upload test.
