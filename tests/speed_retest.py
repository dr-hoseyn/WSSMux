"""Compare complete matched trials from the download retest (Python 3)."""
import csv
import math
import random
from collections import defaultdict
from pathlib import Path


def load(path):
    trials = defaultdict(dict)
    with path.open(newline="") as source:
        for row in csv.DictReader(source):
            loss = int(row["target_loss_pct"])
            seed = int(row["seed"])
            batch = int(row["batch"])
            size = 0.5 if batch == 0 else (1 if loss else 32)
            users = 1 if loss else 4
            assert float(row["MiB_per_user"]) == size
            assert int(row["users"]) == users
            assert int(row["simulated_rtt_ms"]) == (160 if loss else 20)
            seconds = float(row["elapsed_s"])
            assert seconds > 0 and math.isfinite(seconds)
            batches = trials[loss, seed, row["variant"]]
            assert batch not in batches
            batches[batch] = seconds
    return trials


def change(control, candidate, rng):
    def ratio(indices):
        return 100 * (sum(control[i] for i in indices) /
                      sum(candidate[i] for i in indices) - 1)

    indices = range(len(control))
    draws = sorted(ratio(rng.choices(indices, k=len(indices))) for _ in range(10000))
    return f"{ratio(indices):+.2f}% [{draws[250]:+.2f}, {draws[9749]:+.2f}]"


def main():
    trials = load(Path(__file__).resolve().parents[1] / "results/speed-retest.csv")
    rng = random.Random(44)
    for loss, seeds, variants in (
        (0, range(43, 49), ("ref", "old", "final")),
        (3, range(51, 69), ("ref", "old", "final")),
        (5, range(51, 69), ("ref", "old", "final")),
        (0, range(69, 81), ("old", "final")),
    ):
        print("Seeds", seeds.start, "to", seeds.stop - 1)
        count = 3 if loss else 4
        megabits = (1 if loss else 128) * 8 * 2**20 / 1e6
        times = {}
        for variant in variants:
            times[variant] = []
            for seed in seeds:
                batches = trials.pop((loss, seed, variant))
                assert set(batches) == set(range(count + 1))
                times[variant].append(sum(batches[i] for i in range(1, count + 1)))
            rate = megabits * count * len(seeds) / sum(times[variant])
            print(f"{loss}% {variant} {rate:.5f} Mbps")
        for variant in variants[:-1]:
            print("vs", variant, change(times[variant], times["final"], rng))
    assert not trials


if __name__ == "__main__":
    main()
