"""Verify paired speed.sh logs and export every batch, including warmup."""
import csv
import io
import json
import math
import random
import re
import sys
from pathlib import Path


def netem_stats(text, delay, loss, trial, extended, path):
    # tc can list other queues after netem. Read only its own counters.
    lines = text.splitlines()
    indices = [i for i, line in enumerate(lines) if line.startswith("qdisc netem ")]
    if len(indices) != 1 or indices[0] + 1 >= len(lines):
        raise ValueError(f"{path}: expected one netem queue with counters")
    i = indices[0]
    config = lines[i]
    delay_ms = re.search(r"\bdelay (\d+(?:\.\d+)?)ms(?:\s|$)", config)
    loss_pct = re.search(r"\bloss (\d+(?:\.\d+)?)%(?:\s|$)", config)
    if "loss" in config.split() and not loss_pct:
        raise ValueError(f"{path}: unrecognized netem loss")
    actual_loss = float(loss_pct[1]) if loss_pct else 0
    if not delay_ms or float(delay_ms[1]) != delay or actual_loss != loss:
        raise ValueError(f"{path}: unexpected netem delay or loss")
    seed = re.search(r"\bseed (\d+)(?:\s|$)", config)
    if extended and (not seed or int(seed[1]) != trial):
        raise ValueError(f"{path}: incorrect or missing netem seed")
    counters = re.match(r"\s*Sent (\d+) bytes (\d+) pkt \(dropped (\d+),", lines[i+1])
    if not counters or not int(counters[1]) or not int(counters[2]):
        raise ValueError(f"{path}: missing counters or no traffic through netem")
    return int(counters[3]), seed[1] if seed else ""


def valid_batch(batch, users, blocks):
    if not isinstance(batch, dict):
        return False
    for key, expected in (("users", users), ("blocks", blocks)):
        if type(batch.get(key)) is not int or batch[key] != expected:
            return False
    latencies = batch.get("latency_ms")
    if not isinstance(latencies, list) or len(latencies) != users:
        return False
    for value in (batch.get("seconds"), batch.get("mbps"), *latencies):
        if type(value) not in (int, float) or not 0 <= value <= sys.float_info.max:
            return False
    seconds, mbps = batch["seconds"], batch["mbps"]
    # wan.download is nested inside the batch and rounds to 0.1 ms.
    if any(value > seconds * 1000 + 0.05 for value in latencies):
        return False
    # speed.py sends 512 KiB per block. The summary uses elapsed time,
    # while the CSV exports the logged rate. Both must describe the same run.
    return (seconds > 0 and mbps > 0
            and math.isclose(seconds * mbps, 524288 * blocks * users * 8 / 1e6))


def analyze(folder, output, profile=False):
    rng = random.Random(134)
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(["rtt_ms", "loss_pct", "users", "trial", "variant", "batch",
                     "MiB_each", "seconds", "Mbps", "carriers", "trial_drops", "netem_seed",
                     "trial_paired_setups"])
    extended = (folder / "trials-0-4").is_dir()
    cases = [(0, 4), (3, 1), (5, 1)]
    if extended:
        cases += [(3, 4), (5, 4)]
        if (folder / "trials-1-1").is_dir():
            cases += [(1, 1), (1, 4)]
    for loss, users in cases:
        times = {"before": [], "after": []}
        delay, blocks, rounds = (80, 2, 6 if profile else 3) if loss else (10, 64, 4)
        suffix = f"-{users}" if extended else ""
        directory = folder / f"trials-{loss}{suffix}"
        ids = sorted(int(p.stem.split("-")[1]) for p in directory.glob("before-*.log"))
        if len(ids) != 12 or ids != list(range(ids[0], ids[0] + 12)):
            raise ValueError(f"{directory}: expected 12 consecutive trial IDs")
        if {p.name for p in directory.glob("after-*.log")} != {f"after-{i}.log" for i in ids}:
            raise ValueError(f"{directory}: unmatched trial IDs")
        if loss == 0:
            initial = ids
        if ids != initial:
            raise ValueError(f"{directory}: trial IDs differ across cases")
        for trial in ids:
            for variant, elapsed in times.items():
                path = directory / f"{variant}-{trial}.log"
                text = path.read_text()
                if f"/{variant} delay {delay} loss {loss} " not in text:
                    raise ValueError(f"{path}: incorrect trial header")
                if "Traceback" in text or "panicked" in text:
                    raise ValueError(f"{path}: trial failed")
                batches = [json.loads(x) for x in text.splitlines() if x.startswith('{"users"')]
                carriers = re.findall(r"^carriers (\d+)", text, re.M)
                drops, seed = netem_stats(text, delay, loss, trial, extended, path)
                paired = re.search(r"^paired (\d+)", text, re.M)
                if len(batches) != rounds + 1 or len(carriers) != rounds:
                    raise ValueError(f"{path}: incomplete or duplicate batches")
                for i, batch in enumerate(batches):
                    if not valid_batch(batch, users, blocks if i else 1):
                        raise ValueError(f"{path}: invalid batch {i}")
                    writer.writerow([delay * 2, loss, users, trial, variant, i,
                                     batch["blocks"] / 2, batch["seconds"], batch["mbps"],
                                     carriers[i-1] if i else "", drops,
                                     seed,
                                     paired.group(1) if paired else ""])
                elapsed.append(sum(b["seconds"] for b in batches[1:]))
        before, after = times.values()
        bits = 524288 * blocks * users * 8 * rounds * len(before)

        def delta(indices):
            return 100 * (sum(before[j] for j in indices) / sum(after[j] for j in indices) - 1)

        trials = range(len(before))
        samples = sorted(delta(rng.choices(trials, k=len(before))) for _ in range(10000))
        print(loss, users, bits / sum(before) / 1e6, bits / sum(after) / 1e6,
              delta(trials), samples[250], samples[9749])


if __name__ == "__main__":
    # Validate all inputs before replacing a previous report.
    out = io.StringIO()
    analyze(Path(sys.argv[1]), out, profile="--profile" in sys.argv[3:])
    Path(sys.argv[2]).write_text(out.getvalue(), encoding="utf-8", newline="")
