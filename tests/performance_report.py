"""Run matched trials using the existing high-concurrency WSSMux workload."""

import argparse
import json
from pathlib import Path
import statistics
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("users", type=int)
    parser.add_argument("reports", type=Path)
    parser.add_argument("--gigabit", action="store_true")
    args = parser.parse_args()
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
            lines = log.read_text(encoding="utf-8").splitlines()
            metric_lines = [line for line in lines if line.startswith('{"stable":')]
            if len(metric_lines) != 1:
                raise RuntimeError(f"Expected one metric record in {log}")
            pair[label] = json.loads(metric_lines[0])
        trials.append({"order": order, **pair})

    metrics = {
        "Mbps": ("Bulk throughput (Mbit/s)", -1),
        "cpu_cores": ("CPU cores during bulk traffic", 1),
        "rss_MiB": ("Combined RSS (MiB)", 1),
        "p50_ms": ("p50 probe RTT (ms)", 1),
        "p95_ms": ("p95 probe RTT (ms)", 1),
        "p99_ms": ("p99 probe RTT (ms)", 1),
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
        review = "Repeat on dedicated hardware" if changes and all(worse * c > 10 for c in changes) else ""
        print(f"| {title} | {statistics.median(before):.3f} | {statistics.median(after):.3f} | {change} | {review} |")
    print(f"| Executable bytes | {sizes['base']} | {sizes['candidate']} | "
          f"{100 * (sizes['candidate'] / sizes['base'] - 1):+.1f}% | |")


if __name__ == "__main__":
    main()
