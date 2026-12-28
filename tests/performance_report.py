"""Run matched trials using the existing high-concurrency WSSMux workload."""

import argparse
import json
import math
from pathlib import Path
import statistics
import subprocess
import sys

from resource_load import transfer_plan


def read_sample(log, users, paced=False):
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
    if "one_way_ms" in sample:
        values = sample["one_way_ms"]
        if (not isinstance(values, list) or len(values) != users
                or any(type(x) not in (int, float) or not 0 <= x <= sys.float_info.max for x in values)):
            raise ValueError(f"Invalid probe series in {log}")
        ordered = sorted(values)
        if any(ordered[users * p // 100] != sample[f"p{p}_ms"] for p in (50, 95, 99)):
            raise ValueError(f"Probe series disagrees with percentiles in {log}")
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
    args = parser.parse_args()
    if args.users < 1:
        parser.error("connection count must be positive")
    args.reports.mkdir(parents=True, exist_ok=True)
    binaries = {"base": args.base.resolve(), "candidate": args.candidate.resolve()}
    harness = Path(__file__).with_name("resource_load.py")
    trials = []
    for trial in range(4):
        order = list(binaries) if trial % 2 == 0 else list(reversed(binaries))
        pair = {}
        for label in order:
            command = [sys.executable, "-B", str(harness), str(binaries[label]), str(args.users)]
            if args.gigabit:
                command.append("--gigabit")
            log = args.reports / f"trial-{trial + 1}-{label}.log"
            with log.open("w", encoding="utf-8") as output:
                subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, check=True, timeout=600)
            pair[label] = read_sample(log, args.users, args.gigabit)
        trials.append({"order": order, **pair})

    metrics = {
        "Mbps": ("Bulk throughput (Mbit/s)", -1),
        "cpu_cores": ("CPU cores during bulk traffic", 1),
        "cpu_seconds": ("Combined CPU seconds per transfer", 1),
        "rss_MiB": ("Combined RSS (MiB)", 1),
        "p50_ms": ("p50 one-way delivery (ms)", 1),
        "p95_ms": ("p95 one-way delivery (ms)", 1),
        "p99_ms": ("p99 one-way delivery (ms)", 1),
        "handles_or_fds": ("Open descriptors", 1),
    }
    sizes = {label: path.stat().st_size for label, path in binaries.items()}
    report = {"users": args.users, "paced": args.gigabit, "binary_bytes": sizes, "trials": trials}
    (args.reports / "comparison.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"## WSSMux loopback, {args.users} connections\n")
    print("| Metric | Base median | Candidate median | Paired change | Review |")
    print("|---|---:|---:|---:|---|")
    for key, (title, worse) in metrics.items():
        before = [trial["base"][key] for trial in trials]
        after = [trial["candidate"][key] for trial in trials]
        changes = [100 * (y / x - 1) for x, y in zip(before, after, strict=True)] if all(before) else []
        change = f"{statistics.median(changes):+.1f}%" if changes else "n/a"
        review = "Repeat on dedicated hardware" if changes and worse * statistics.median(changes) > 10 else ""
        print(f"| {title} | {statistics.median(before):.3f} | {statistics.median(after):.3f} | {change} | {review} |")
    print(f"| Executable bytes | {sizes['base']} | {sizes['candidate']} | "
          f"{100 * (sizes['candidate'] / sizes['base'] - 1):+.1f}% | |")


if __name__ == "__main__":
    main()
