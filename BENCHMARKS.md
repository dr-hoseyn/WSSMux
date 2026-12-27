# WSSMux comparison on Linux loopback

The Rust workspace contains Air. Direct is the prior baseline. Lean uses the same relay changes as Air without the compact short-message grouping. The [patches](variants/) each start from Air. The integrated Linux builds now default to Rust for supported configurations. These standalone measurements predate integration and exclude the Go supervisor. Real-route validation is still pending.

## Historical measurements

These are the original lab measurements before source formatting and test packaging. The guest ran Linux 7.0.0-44-generic on eight KVM vCPUs (QEMU Virtual CPU version 2.5+, AES and PCLMUL) with about 15 GiB RAM. Both endpoints, generator and echo target shared an isolated loopback namespace, a 3 GiB group limit and a 65,536 file descriptor limit. Each endpoint had three workers, the generator two, with four data carriers and one control connection. Jobs ran serially with varying arm order. Each arm started new services.

| Workload | Metric | Go | Direct | Air |
|---|---|---:|---:|---:|
| Paced mixed, 1,024 streams, 16 s | MiB/s | 62.377 | 62.375 | 62.378 |
| | Mean CPU cores | 3.055 | 1.215 | 1.189 |
| | Interactive P99 ms | 199.94 | 101.13 | 82.93 |
| Saturated mixed, 1,024 streams, 20 s | MiB/s | 183.43 | 341.81 | 344.98 |
| | Mean CPU cores | 5.559 | 5.063 | 5.039 |
| | Interactive P99 ms | 210.38 | 130.99 | 131.57 |
| | Peak RSS MiB | 133.25 | 198.35 | 193.81 |
| Client replacement, 5,000 active | Replacement P99 ms | — | 2074 | 2038 |
| | Interactive P99 ms | — | 43.75 | 38.40 |
| | Estimated CPU seconds | — | 6.125 | 6.060 |

The mixed rows use four runs per arm. The paced workload limits offered throughput. Air improved mean CPU in only two paired runs and interactive P99 in three. Saturated interactive P99 rose 0.44% by median. The four-stream paced bulk runs also show higher P99.9 and RSS than Direct. Recovery used six pairs. Air improved interactive P99 in five and replacement P99 in three. Lean improved replacement P99 in six of six against its own controls, with 1.13% more mean cores. The small samples include exploratory runs and follow-ups prompted by variance. They cannot establish production performance or consistent CPU savings.

[Per-arm data](results/arms.csv), [paired changes](results/changes_pct.csv), [group medians](results/summary.csv), [ratios of medians](results/median_changes.csv), [recovery runs](results/recovery.csv) and [recovery medians](results/restore_medians.csv) retain the separate comparison groups. A positive change indicates an increase. OrigLeanp used a historical Rust16 control. The seven-second z screens are excluded from capacity estimates. The four-stream f jobs were paced at 140 MiB/s for 12 seconds.

## Repeating the workload

Use Linux with a clean environment and an isolated unprivileged loopback lab. Begin in experimental/wssmux with Cargo's default target directory. The following uses an independent copy of the Rust workspace for Direct. Run once per fresh lab. Keep the generated test certificates and executable directory private.

```sh
set -eu
lab=$(mktemp -d)
python3 -B interop/check.py --bench-dir "$lab/bin"
cp -R interop/pki "$lab/bin/pki"
git archive --format=tar HEAD:experimental/wssmux | tar -xf - -C "$lab"
git -C ../.. apply --check experimental/wssmux/variants/Direct.patch
patch -d "$lab" -p3 < variants/Direct.patch
(cd "$lab" && cargo build --locked --release -p wssmux)
cp "$lab/target/release/wssmux" "$lab/bin/eight"
cd "$lab/bin"
ulimit -n 65536
export GOMAXPROCS=2 S4_PKI=pki
for job in s10yp1 s10yp0 s10yp3 s10yp2 s10yp4 s10yp5 s10ym1 s10yr3 s10ym5 s10yr0 s10yf1 s10yf5 s10ym0 s10yr1 s10ym3 s10yr5
do
  timeout -k 3 210 ./bench "$job" > "$job.log"
  grep -Fx "PASS $job" "$job.log"
done
```

The controller selects `go7` for Go, `eight` for Step (Direct), and `w7` for Trial (Air). It applies the historical worker overrides when launching each endpoint. Keep controller and service output separate from the source tree. To compare Lean instead, apply Lean.patch to a second fresh archive, build the release executable and use it as `w7`. [Job order](results/runs.csv) records the historical mode arguments. Use paired controls for each alternative. Only the documented workloads are supported by this package. The original controller includes other experiments that require additional binaries.

## Accounting

Throughput counts verified application bytes in both directions. CPU per GiB divides both service processes' user and kernel seconds including startup and teardown by verified payload. Mean cores divide these seconds by the longer endpoint lifetime. RSS sums endpoint high-water marks. Generator and echo costs are excluded.

Latency is application round-trip time with nearest-rank percentiles. Three interactive 64-byte streams compete with delayed readers, a stalled consumer and bulk traffic. The paced mixed case has 144 interactive exchanges, so the second slowest determines P99. Interactive P99.9 is omitted below 1,000 observations.

Recovery starts at the controller cut and ends at each first valid replacement echo. It includes client launch and stale socket retirement. Up to 128 admissions proceed concurrently. Thirty-two background streams carry 1,024 short messages and another 32 carry larger payloads. Completion requires 5,000 distinct successful rows, restoration to 5,000 active targets and zero targets and active streams after drain.

Recovery CPU uses the change in server user and kernel ticks plus new client ticks at 100 Hz. The window starts before the cut and ends at the restored snapshot, beyond P99. The terminated client's final partial second is excluded. Treat these estimates separately from ordinary CPU per GiB.

## Real-route TCP echo comparison (Python 3.9+)

Run a temporary echo target on the backend, reachable through the configured
TCP map. Use a dedicated test port. For a direct baseline bind to a private
interface reachable from the generator and restrict access to that generator.

    python3 tests/route_probe.py 127.0.0.1 9000 --serve

From the same generator run against the mapped listener and, if reachable,
the direct endpoint. Substitute the actual addresses and ports.

    python3 tests/route_probe.py TUNNEL_HOST 10000 --seconds 60
    python3 tests/route_probe.py DIRECT_HOST 9000 --seconds 60

Each JSON line reports one load level (0, 1, 8 persistent connections).
Each worker waits for a 32 KiB echo before sending again. Throughput counts
returned payload only and is RTT-sensitive. For download capacity use a
separate one-way transfer. Probes open a fresh TCP connection and verify a
four-byte echo. P99 includes connection setup and successful probes only.
Failures combine bulk and probe errors. Compare sample counts and failures
alongside latency. Record CPU at both endpoints during each run.

Repeat with client frame = 16384 versus 32768, restarting the test client
between runs. Alternate order over at least three pairs. For recovery use
--connections 0 --seconds 120 and interrupt the primary test route mid-run
with a working backup. Compare interval = 5 versus 3 with other settings
fixed. Check client events for actual route switches and unwanted switches
during stable runs. max_success_gap_s includes polling delay and only counts
gaps bounded by two successes. An outage lasting through the end requires a
longer run. Stop the echo server after testing.
