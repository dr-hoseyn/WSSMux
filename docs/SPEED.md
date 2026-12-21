# Download throughput

## Restore the 9907fde release behavior

The previous PR revision ec12280 delayed fast-pair expansion until the
fourth user and could request two carriers at once. The server again
requests one spare when the third user reaches a busy fast pair. A fourth
user arriving while that request is pending does not trigger a second
request. The existing slow-setup policy and descriptor limits remain in
place. The new regression test is `fast_pair_requests_one_spare_on_third_user`.

The [comparison with ec12280](https://github.com/dr-hoseyn/WSSMux/actions/runs/50670640358)
uses different release binaries. The [timing control](https://github.com/dr-hoseyn/WSSMux/actions/runs/50670637252)
independently built 9907fde and c5e499f and required byte equality with
`cmp` before measuring. Both Linux binaries and the restored binary in
the first run had SHA-256
`c0c59ee7bbc5333ecae560a7c9ed35fa24a2477b5cccf136b18a75dde0322e6d`.

| Baseline | RTT | Loss | Users | Before Mbps | Restored Mbps | Change | 95% interval |
|---|---:|---:|---:|---:|---:|---:|---:|
| ec12280 | 20 ms | 0% | 4 | 1319.41771 | 1062.94137 | -19.44% | [-52.41%, +56.62%] |
| ec12280 | 160 ms | 3% | 1 | 0.65107 | 0.63499 | -2.47% | [-9.95%, +6.49%] |
| ec12280 | 160 ms | 5% | 1 | 0.42189 | 0.41923 | -0.63% | [-6.61%, +5.23%] |
| 9907fde control | 20 ms | 0% | 4 | 911.14804 | 866.33867 | -4.92% | [-39.64%, +65.12%] |
| 9907fde control | 160 ms | 3% | 1 | 0.63555 | 0.63378 | -0.28% | [-6.41%, +7.12%] |
| 9907fde control | 160 ms | 5% | 1 | 0.40734 | 0.41119 | +0.94% | [-4.87%, +6.67%] |

The control rows measure run-to-run variation with identical code.
The earlier -23.34% and -3.31% were point estimates from a different
comparison. Restoring the exact release removes any code difference
relative to that baseline. It cannot guarantee equal measured rates.
The previous scheduling change did not alter the single-stream data
path. This rollback introduces no new loss recovery algorithm.

Each row uses twelve paired trials (netem seeds 81–92), with 48 measured
four-user batches or 36 measured solo downloads per build. Rates use
total verified bits divided by total measured seconds, excluding warm-up.
Intervals use a paired bootstrap over whole trials. See the [method](#method-for-all-ci-comparisons)
and raw CSVs for the [rollback](../results/paired-rollback.csv) and
[control](../results/paired-control.csv). For the control select both
retest and require_identical in WAN builds. Ordinary comparisons still
reject identical binaries.

## Superseded four-user experiment (188d84f)

In 188d84f on fast links with two carriers, the third concurrent user used
the pair. A fourth could request up to two more carriers for subsequent
streams. Both requests check the session ceiling and pending demand.
Current streams stay on their original carrier. This can consume two
extra sockets and TLS handshakes per endpoint. Slow setup behavior and
the single-stream transfer path remain unchanged from d867a29.

| Comparison | Loss | Users | Before Mbps | Updated Mbps | Change | 95% interval |
|---|---:|---:|---:|---:|---:|---:|
| d867a29 final | 0% | 4 | 1218.49165 | 1775.49033 | +45.71% | [+7.72%, +89.24%] |
| d867a29 final | 3% | 1 | 0.63935 | 0.66095 | +3.38% | [-9.71%, +18.24%] |
| d867a29 final | 5% | 1 | 0.41440 | 0.41160 | -0.67% | [-6.60%, +6.89%] |
| 9907fde final | 0% | 4 | 1021.56023 | 783.08468 | -23.34% | [-55.47%, +30.70%] |
| 9907fde final | 3% | 1 | 0.60303 | 0.62414 | +3.50% | [-3.25%, +11.10%] |
| 9907fde final | 5% | 1 | 0.42284 | 0.40883 | -3.31% | [-9.40%, +2.63%] |

The final rows use 188d84f against the [previous PR](https://github.com/dr-hoseyn/WSSMux/actions/runs/50669480741)
and the [earlier baseline](https://github.com/dr-hoseyn/WSSMux/actions/runs/50669484411).
[Previous PR data](../results/paired-current.csv) and [earlier baseline data](../results/paired-earlier.csv).

Compared with d867a29, four-user throughput rose 45.71% and 36 of 48
updated snapshots showed four carriers, up from zero. Against 9907fde
the rate fell 23.34% on a different runner with a wide interval. The
older 3.64% figure pooled two VPS workloads. These CI runs cannot
establish that the regression has been fixed. With one user the 3%
estimates improved and the 5% estimates declined. All four single-user
intervals include zero. The scheduling change does not speed up a lone
stream. Treat single-user differences as inconclusive.

### Discarded read-ahead experiments

We tried overlapping one nonblocking source read with completion of the
previous bulk write. A stalled writer could hold a buffer grant longer.
We removed this change because gains varied in sign between comparisons.

| Comparison | Loss | Users | Before Mbps | Updated Mbps | Change | 95% interval |
|---|---:|---:|---:|---:|---:|---:|
| d867a29 random | 0% | 4 | 1301.62391 | 1264.76989 | -2.83% | [-24.60%, +29.28%] |
| d867a29 random | 3% | 1 | 0.61976 | 0.63937 | +3.17% | [-14.09%, +24.39%] |
| d867a29 random | 5% | 1 | 0.40314 | 0.41420 | +2.74% | [-6.33%, +12.15%] |
| d867a29 fixed | 0% | 4 | 1534.42613 | 1494.17658 | -2.62% | [-17.14%, +13.53%] |
| d867a29 fixed | 3% | 1 | 0.63593 | 0.62508 | -1.71% | [-7.84%, +7.26%] |
| d867a29 fixed | 5% | 1 | 0.40108 | 0.42690 | +6.44% | [+2.57%, +10.62%] |
| d867a29 solo | 0% | 4 | 784.91770 | 582.07465 | -25.84% | [-57.19%, +27.78%] |
| d867a29 solo | 3% | 1 | 0.64626 | 0.66819 | +3.39% | [-13.53%, +18.86%] |
| d867a29 solo | 5% | 1 | 0.40506 | 0.39374 | -2.79% | [-7.65%, +2.93%] |
| 9907fde solo | 0% | 4 | 1222.13114 | 1150.81365 | -5.84% | [-41.70%, +55.65%] |
| 9907fde solo | 3% | 1 | 0.62981 | 0.61150 | -2.91% | [-10.57%, +4.88%] |
| 9907fde solo | 5% | 1 | 0.40616 | 0.40893 | +0.68% | [-4.18%, +5.17%] |

Each row compares binaries built in the same workflow. The initial
[random trial](https://github.com/dr-hoseyn/WSSMux/actions/runs/50667813021)
used 82536ad. A capability check incorrectly disabled fixed seeds.
The [fixed repeat](https://github.com/dr-hoseyn/WSSMux/actions/runs/50668263354)
used 9bfae9d with the same production code. Both versions staged bulk
reads even on shared carriers. Both measured lower four-user throughput.
The two solo rows per scenario use 7f9868c with staging limited to one
registered stream at admission. See the [PR comparison](https://github.com/dr-hoseyn/WSSMux/actions/runs/50668747643)
and [earlier baseline comparison](https://github.com/dr-hoseyn/WSSMux/actions/runs/50668787489). The baseline d867a29 is the PR
before read-ahead. The earlier 9907fde was the comparator for the previous
combined 3.64% decline.

### Method for all CI comparisons

Each scenario ran on a separate GitHub Actions runner. At 20 ms RTT
and zero target loss, 12 trials per build ran serially with alternating
build order. Each trial measured four batches of four users downloading
32 MiB each. At 160 ms with random loss in both directions, 12 trials per
build ran concurrently in independent namespaces with three measured 1 MiB
downloads each. Rates exclude warm-up and use total verified bits divided
by summed elapsed time. The 95% intervals resample paired trial IDs 10,000
times. Random runs pair by trial number only. Even equal seeds can produce
different packet timing and drop counts. Shared host effects are outside
the intervals. This simulation cannot establish performance on a live route.

Raw data includes warm-ups, trial-wide drop counts and actual netem seeds
for the [random run](../results/paired-random.csv), [fixed run](../results/paired-fixed.csv),
[solo run](../results/paired-solo.csv) and [prior baseline](../results/paired-prior.csv). To reproduce, dispatch
WAN builds with a full ancestor SHA and the retest checkbox selected.
Download and analyze the trial logs with

```sh
gh run download RUN_ID -p 'trials-*' -D logs
python3 tests/paired.py logs rates.csv
```

## Earlier retest with warm connections (89b7ff2)

With two or three ready carriers and fast setup, the server assigned
a second user to each carrier before requesting another spare. Four
concurrent users can share two established TCP connections. A fifth can
trigger expansion when both hold two users. Slow setups keep the earlier
parallel growth policy. Capacity limits and idle retirement still apply.
The latest policy supersedes this fifth-user threshold.

| RTT, loss, users | Batches per build | Reference Mbps | Prior PR Mbps | Updated Mbps | vs reference | vs prior PR |
|---|---:|---:|---:|---:|---:|---:|
| 20 ms, 0%, 4 with concurrent WAN tests | 24 | 543.944 | 705.998 | 557.663 | +2.52% | -21.01% |
| 160 ms, 3%, 1 | 54 | 0.62682 | 0.61703 | 0.59648 | -4.84% | -3.33% |
| 160 ms, 5%, 1 | 54 | 0.42263 | 0.41431 | 0.42093 | -0.40% | +1.60% |
| 20 ms, 0%, 4 without concurrent WAN tests | 48 | — | 584.663 | 619.813 | — | +6.01% |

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
69–80), alternating which build ran first, without other benchmark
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

- At the default secure frame setting, a normal 32 KiB read can group
  a 32,752-byte payload and its 16-byte tail into one writer turn. Bulk reads
  keep the four-frame alignment. Four full smux payloads plus their headers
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
