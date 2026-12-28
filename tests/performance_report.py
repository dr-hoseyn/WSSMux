"""Run matched trials using the existing high-concurrency WSSMux workload."""

import argparse
import json
import math
from pathlib import Path
import random
import statistics
import subprocess
import sys

from resource_load import transfer_plan


def ordered_probes(values, count, log):
    if (not isinstance(values, list) or len(values) != count
            or any(type(x) not in (int, float) or not 0 <= x <= sys.float_info.max for x in values)):
        raise ValueError(f"Invalid probe series in {log}")
    return sorted(values)


def median_interval(changes):
    """Distribution-free two-sided interval for independent paired changes.

    Choose the narrowest symmetric order statistics with >=95% coverage
    under a binomial sign test. A sweep is never an independent replicate.
    """
    ordered = sorted(changes)
    n = len(ordered)
    tail = 0
    interval = None
    for i in range(n // 2):
        tail += math.comb(n, i)
        if 40 * tail > 2**n:
            break
        interval = [ordered[i], ordered[-1-i]]
    return interval


def read_sample(log, users, paced=False, probe_seed=None):
    lines = log.read_text(encoding="utf-8").splitlines()
    records = [line for line in lines if line.startswith('{"stable":')]
    if len(records) != 1:
        raise ValueError(f"Expected one metric record in {log}")
    sample = json.loads(records[0])
    if type(sample["stable"]) is not int or sample["stable"] != users:
        raise ValueError(f"Expected {users} stable connections in {log}")
    for key in ("seconds", "Mbps", "cpu_cores", "rss_MiB", "handles_or_fds",
                "p50_ms", "p95_ms", "p99_ms"):
        value = sample.get(key)
        if type(value) not in (int, float) or not 0 <= value <= sys.float_info.max:
            raise ValueError(f"Missing or invalid {key} in {log}")
    if not sample["seconds"] or not sample["Mbps"]:
        raise ValueError(f"Empty transfer in {log}")
    producers, rounds, block_size = transfer_plan(users, paced)
    expected_mbits = producers * rounds * block_size * 8 / 1e6
    if not math.isclose(sample["seconds"] * sample["Mbps"], expected_mbits):
        raise ValueError(f"Inconsistent transfer size in {log}")
    if not sample["p50_ms"] <= sample["p95_ms"] <= sample["p99_ms"]:
        raise ValueError(f"Inconsistent probe percentiles in {log}")
    if "one_way_ms" in sample or probe_seed is not None:
        ordered = ordered_probes(sample.get("one_way_ms"), users, log)
        if any(ordered[users * p // 100] != sample[f"p{p}_ms"] for p in (50, 95, 99)):
            raise ValueError(f"Probe series disagrees with percentiles in {log}")
    if probe_seed is not None or "steady_one_way_ms" in sample:
        if probe_seed is not None and sample.get("probe_seed") != probe_seed:
            raise ValueError(f"Unexpected probe seed in {log}")
        count = math.ceil(10_000 / users) * users
        ordered = ordered_probes(sample.get("steady_one_way_ms"), count, log)
        for p in (50, 95, 99):
            sample[f"steady_p{p}_ms"] = ordered[math.ceil(count * p / 100) - 1]
    # A faster transfer can use more cores for less time.
    sample["cpu_seconds"] = sample["cpu_cores"] * sample["seconds"]
    return sample


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("users", type=int)
    parser.add_argument("reports", type=Path)
    parser.add_argument("--gigabit", action="store_true")
    parser.add_argument("--pairs", type=int, default=10)
    parser.add_argument("--seed", type=int, default=142)
    args = parser.parse_args()
    if args.users < 1:
        parser.error("connection count must be positive")
    if args.pairs < 2 or args.pairs % 2:
        parser.error("--pairs must be a positive even number")
    args.reports.mkdir(parents=True, exist_ok=True)
    binaries = {"base": args.base.resolve(), "candidate": args.candidate.resolve()}
    harness = Path(__file__).with_name("resource_load.py")
    trials = []
    orders = [list(binaries), list(reversed(binaries))] * (args.pairs // 2)
    random.Random(args.seed).shuffle(orders)
    for trial, order in enumerate(orders):
        probe_seed = args.seed + trial
        pair = {}
        for label in order:
            command = [sys.executable, "-B", str(harness), str(binaries[label]), str(args.users),
                       "--probe-seed", str(probe_seed)]
            if args.gigabit:
                command.append("--gigabit")
            log = args.reports / f"trial-{trial + 1}-{label}.log"
            # Peer diagnostics must not interleave with a large JSON record.
            with log.open("w") as output, log.with_suffix(".stderr").open("w") as errors:
                subprocess.run(command, stdout=output, stderr=errors, check=True, timeout=600)
            pair[label] = read_sample(log, args.users, args.gigabit, probe_seed)
        trials.append({"order": order, **pair})

    metrics = {
        "Mbps": ("Bulk throughput (Mbit/s)", -1),
        "cpu_cores": ("CPU cores during bulk traffic", 1),
        "cpu_seconds": ("Combined CPU seconds per transfer", 1),
        "rss_MiB": ("Combined RSS (MiB)", 1),
        **{f"p{p}_ms": (f"First sweep p{p} one-way (ms)", 1) for p in (50, 95, 99)},
        **{f"steady_p{p}_ms": (f"Repeated p{p} one-way (ms)", 1) for p in (50, 95, 99)},
        "handles_or_fds": ("Open descriptors", 1),
    }
    sizes = {label: path.stat().st_size for label, path in binaries.items()}
    report = {"users": args.users, "paced": args.gigabit, "binary_bytes": sizes, "trials": trials,
              "seed": args.seed, "paired": {}}
    print(f"## WSSMux loopback, {args.users} connections\n")
    print("| Metric | Base median | Candidate median | Paired change | 95% interval | Review |")
    print("|---|---:|---:|---:|---:|---|")
    for key, (title, worse) in metrics.items():
        before = [trial["base"][key] for trial in trials]
        after = [trial["candidate"][key] for trial in trials]
        changes = [100 * (y / x - 1) for x, y in zip(before, after, strict=True)] if all(before) else []
        change = f"{statistics.median(changes):+.1f}%" if changes else "n/a"
        interval = median_interval(changes)
        report["paired"][key] = {"changes_pct": changes, "median_interval_pct": interval}
        bounds = f"{interval[0]:+.1f}% to {interval[1]:+.1f}%" if interval else "n/a"
        review = "Inconclusive" if not interval else ""
        if interval and max(worse * c for c in interval) > 10:
            review = "Repeat on dedicated hardware"
        print(f"| {title} | {statistics.median(before):.3f} | {statistics.median(after):.3f} | {change} | {bounds} | {review} |")
    print(f"| Executable bytes | {sizes['base']} | {sizes['candidate']} | "
          f"{100 * (sizes['candidate'] / sizes['base'] - 1):+.1f}% | | |")
    (args.reports / "comparison.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
