"""Compare release binaries with short opens competing with sustained downloads."""
import asyncio
import itertools
import json
import random
import statistics
import sys
import time
from pathlib import Path

import lab

CHUNK = b"x" * 65536


async def backend(reader, writer):
    try:
        if await reader.readexactly(1) == b"B":
            for _ in range(256):
                writer.write(CHUNK)
                await writer.drain()
        else:
            writer.write(b"s")
    finally:
        writer.close()


async def request(bulk):
    start = time.monotonic()
    reader, writer = await asyncio.open_connection(lab.HOST, lab.USER)
    try:
        writer.write(b"B" if bulk else b"s")
        writer.write_eof()
        if bulk:
            for _ in range(256):
                assert await reader.readexactly(len(CHUNK)) == CHUNK
        else:
            assert await reader.readexactly(1) == b"s"
        assert await reader.read(1) == b""
    finally:
        writer.close()
        await writer.wait_closed()
    return (time.monotonic() - start) * 1000


def switches(pair):
    total = 0
    for proc in pair:
        for thread in Path(f"/proc/{proc.pid}/task").iterdir():
            for line in (thread / "status").read_text().splitlines():
                if "ctxt_switches:" in line:
                    total += int(line.split()[1])
    return total


async def trial(binary, pool, users, load_aware=False, profile=False):
    server = lab.start("server", binary=binary, sessions=pool, version="2", load_aware=load_aware)
    try:
        client = lab.start("client", binary=binary, sessions=pool, pool=pool, version="2")
        try:
            status = lab.ROOT / "server.json"
            await lab.wait_for(lambda: status.exists() and
                               json.loads(status.read_text())["carriers"] == pool)
            await asyncio.gather(*(request(False) for _ in range(16)))
            def counters():
                return json.loads(status.read_text())["scheduler_profile"]

            def total(snapshot):
                return sum(row[0] for row in snapshot.values())

            if profile:
                await lab.wait_for(lambda: total(counters()) >= 16)
                initial = counters()
            pair = (server, client)
            def resources():
                return [sum(col) for col in zip(*map(lab.sample, pair))]
            cpu, *_ = resources()
            ctx = switches(pair)
            start = time.monotonic()
            async def bulk_worker():
                completed = 0
                while time.monotonic() - start < 6:
                    await request(True)
                    completed += 1
                return completed
            async def short_worker():
                times = []
                while time.monotonic() - start < 6:
                    times.append(await request(False))
                return times
            bulk_a, bulk_b, *groups = await asyncio.gather(bulk_worker(), bulk_worker(),
                                                           *(short_worker() for _ in range(users)))
            elapsed = time.monotonic() - start
            after, rss, fds, threads = resources()
            times = sorted(t for group in groups for t in group)
            delivered = ((bulk_a + bulk_b) * 16 * 1048576 + len(times))
            if profile:
                calls = len(times) + bulk_a + bulk_b
                await lab.wait_for(lambda: total(counters()) >= total(initial) + calls)
                final = counters()
                return {key: [end - start for end, start in zip(final[key], initial[key])]
                        for key in final}
            return dict(short_p99_ms=times[int(len(times)*.99)],
                        mbps=8 * delivered / elapsed / 1e6,
                        cpu_s_per_gib=(after-cpu) * (1 << 30) / delivered, rss_mib=rss/1048576, fds=fds,
                        threads=threads, switches=switches(pair)-ctx)
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


def paired_interval(baseline, candidate, key):
    # Resample whole matched trials. Individual requests in one run share a
    # runner, backend and carrier pool, and are not independent replicates.
    changes = [100 * (b[key] / a[key] - 1) for a, b in zip(baseline, candidate, strict=True)]
    rng = random.Random(20261221)
    boot = sorted(statistics.median(rng.choices(changes, k=len(changes)))
                  for _ in range(10000))
    return [round(x, 3) for x in (statistics.median(changes), boot[249], boot[9749])]


async def main():
    before, after, profiled, workers = sys.argv[1:]
    builds = {"main": before, "default": after, "load_aware": after}
    users = int(workers)
    pool = 32
    # Twelve matched triplets. Each variant occupies each position four times.
    orders = list(itertools.permutations(builds)) * 2
    random.Random(20261221).shuffle(orders)
    rows = {binary: [] for binary in orders[0]}
    async with await asyncio.start_server(backend, lab.HOST, lab.TARGET):
        for i, order in enumerate(orders):
            for mode in order:
                work = trial(builds[mode], pool, users, load_aware=mode == "load_aware")
                row = await asyncio.wait_for(work, 60)
                rows[mode].append(row)
                print("TRIAL", users, i, mode, json.dumps(row), flush=True)
        for binary, samples in rows.items():
            print("MEDIAN", users, binary, json.dumps({
                key: round(statistics.median(s[key] for s in samples), 3)
                for key in samples[0]}), flush=True)
        for mode, control in (("default", "main"), ("load_aware", "default")):
            print("PAIRED_PERCENT", users, mode, control, json.dumps({
                key: paired_interval(rows[control], rows[mode], key)
                for key in ("short_p99_ms", "mbps", "cpu_s_per_gib")}), flush=True)
        for i in range(3):
            counts = await asyncio.wait_for(trial(profiled, pool, users, load_aware=True, profile=True), 60)
            print("PROFILE", users, i, json.dumps(counts), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
