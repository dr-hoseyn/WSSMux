"""Compare established streams in short interleaved sweeps with an A/A control."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import itertools
import json
import math
from pathlib import Path
import random
import statistics
import tempfile

from performance_report import median_interval
from resource_load import probe, receive, run, transfer_plan


ARMS = ("base", "control", "candidate")


def schedule(groups, rng):
    orders = list(itertools.permutations(ARMS)) * groups
    rng.shuffle(orders)
    return orders


def measure(links, seed):
    count = len(links["base"])
    rng = random.Random(seed)
    orders = schedule(math.ceil(10_000 / (6 * count)), rng)
    values = {arm: [] for arm in ARMS}
    for order in orders:
        indices = list(range(count))
        rng.shuffle(indices)
        for arm in order:
            sockets = links[arm]
            values[arm].extend(probe(*sockets[i]) for i in indices)
    quantiles = {}
    for arm, series in values.items():
        ordered = sorted(series)
        quantiles[arm] = {f"p{p}": ordered[math.ceil(len(series) * p / 100) - 1]
                          for p in (50, 95, 99)}
    return dict(seed=seed, order=orders, one_way_ms=values, quantiles_ms=quantiles)


def stop(peers):
    for process in peers:
        if process.poll() is None:
            process.kill()
    for process in peers:
        process.wait()


def repeat_transfer(pairs):
    producers, rounds, size = transfer_plan(len(pairs), False)
    active = pairs[:producers]
    block = bytes(size)

    def send(user):
        for _ in range(rounds):
            user.sendall(block)

    with ThreadPoolExecutor(2 * producers) as pool:
        jobs = [pool.submit(receive, backend, rounds * size, size) for backend, _ in active]
        jobs.extend(pool.submit(send, user) for _, user in active)
        for job in jobs:
            job.result()


def launch(binaries, users, order, seed, repeat_bulk=False):
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        links = {}
        for arm in order:
            directory = Path(tmp) / arm
            directory.mkdir()
            peers = []
            stack.callback(stop, peers)
            links[arm] = run(binaries[arm], users, directory, peers)
            for pair in links[arm]:
                for sock in pair:
                    stack.callback(sock.close)
        # All arms are live before this untimed pass. No process restarts
        # or additional bulk transfers between the timed sweeps.
        for arm in order:
            for pair in links[arm]:
                probe(*pair)
        group = dict(launch_order=order, **measure(links, seed))
        if repeat_bulk:
            # Move the most recent transfer without restarting any tunnel.
            first = links[order[0]]
            repeat_transfer(first)
            for pair in first:
                probe(*pair)
            for arm in order:
                for pair in links[arm]:
                    probe(*pair)
            group["after_bulk"] = dict(arm=order[0], **measure(links, seed))
        return group


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--users", type=int, default=128)
    parser.add_argument("--groups", type=int, default=12)
    parser.add_argument("--seed", type=int, default=142)
    parser.add_argument("--repeat-bulk", action="store_true")
    args = parser.parse_args()
    if args.groups < 6 or args.groups % 6 or args.users < 1:
        parser.error("use positive users and a positive multiple of six groups")
    binaries = dict(base=args.base.resolve(), control=args.base.resolve(),
                    candidate=args.candidate.resolve())
    hashes = {arm: hashlib.sha256(path.read_bytes()).hexdigest() for arm, path in binaries.items()}
    groups = []
    for i, order in enumerate(schedule(args.groups // 6, random.Random(args.seed))):
        groups.append(launch(binaries, args.users, order, args.seed + i, args.repeat_bulk))
    summary = {}
    for arm in ("control", "candidate"):
        summary[arm] = {}
        for key in ("p50", "p95", "p99"):
            changes = []
            for group in groups:
                q = group["quantiles_ms"]
                if q["base"][key] <= 0:
                    raise ValueError("baseline timing is below clock resolution")
                changes.append(100 * (q[arm][key] / q["base"][key] - 1))
            summary[arm][key] = dict(changes_pct=changes, median_pct=statistics.median(changes),
                                     median_interval_pct=median_interval(changes))
            print(arm, key, summary[arm][key], flush=True)
    result = dict(users=args.users, seed=args.seed, sha256=hashes, groups=groups, summary=summary)
    args.output.write_text(json.dumps(result, allow_nan=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
