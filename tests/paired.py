"""Verify paired speed.sh logs and export every batch, including warmup."""
import csv
import json
import random
import re
import sys
from pathlib import Path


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
        assert len(ids) == 12 and ids == list(range(ids[0], ids[0] + 12))
        if loss == 0:
            initial = ids
        assert ids == initial
        for trial in ids:
            for variant, elapsed in times.items():
                path = directory / f"{variant}-{trial}.log"
                text = path.read_text()
                assert f"/{variant} delay {delay} loss {loss} " in text
                assert "Traceback" not in text and "panicked" not in text
                batches = [json.loads(x) for x in text.splitlines() if x.startswith('{"users"')]
                carriers = re.findall(r"^carriers (\d+)", text, re.M)
                drops = int(re.findall(r"dropped (\d+)", text)[-1])
                seed = re.search(r"^qdisc netem .*? seed (\d+)", text, re.M)
                paired = re.search(r"^paired (\d+)", text, re.M)
                if extended:
                    assert seed and int(seed.group(1)) == trial
                assert len(batches) - 1 == len(carriers) == rounds
                for i, batch in enumerate(batches):
                    assert len(batch["latency_ms"]) == batch["users"] == users
                    assert batch["blocks"] == (blocks if i else 1)
                    assert batch["seconds"] > 0
                    writer.writerow([delay * 2, loss, users, trial, variant, i,
                                     batch["blocks"] / 2, batch["seconds"], batch["mbps"],
                                     carriers[i-1] if i else "", drops,
                                     seed.group(1) if seed else "",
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
    with open(sys.argv[2], "w", newline="") as out:
        analyze(Path(sys.argv[1]), out, profile="--profile" in sys.argv[3:])
