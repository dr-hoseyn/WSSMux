"""Compare release binaries with short opens competing with sustained downloads."""
import asyncio
import json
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


async def trial(binary, pool, users):
    server = lab.start("server", binary=binary, sessions=pool, version="2")
    try:
        client = lab.start("client", binary=binary, sessions=pool, pool=pool, version="2")
        try:
            status = lab.ROOT / "server.json"
            await lab.wait_for(lambda: status.exists() and
                               json.loads(status.read_text())["carriers"] == pool)
            await asyncio.gather(*(request(False) for _ in range(16)))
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
            return dict(short_p99_ms=times[int(len(times)*.99)],
                        mbps=8 * delivered / elapsed / 1e6,
                        cpu_s_per_gib=(after-cpu) * (1 << 30) / delivered, rss_mib=rss/1048576, fds=fds,
                        threads=threads, switches=switches(pair)-ctx)
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


async def main():
    before, after = sys.argv[1:]
    async with await asyncio.start_server(backend, lab.HOST, lab.TARGET):
        for pool, users in ((4, 16), (32, 16), (32, 48)):
            rows = {before: [], after: []}
            for i in range(4):
                for binary in ((before, after) if i % 2 == 0 else (after, before)):
                    sample = await asyncio.wait_for(trial(binary, pool, users), 60)
                    rows[binary].append(sample)
                    print("TRIAL", pool, users, binary, json.dumps(sample), flush=True)
            for binary, samples in rows.items():
                print("MEDIAN", pool, users, binary, json.dumps({
                    key: round(statistics.median(s[key] for s in samples), 3)
                    for key in samples[0]}), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
