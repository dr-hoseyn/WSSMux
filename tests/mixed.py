"""One-way download and interactive traffic for the isolated guest lab."""
import asyncio
import csv
import json
import math
import os
import random
import statistics
import time

# Reproducible, disposable test data. Each guest builds its own reference.
PAYLOAD = random.Random(2026).randbytes(2 * 1024 * 1024)
REQUEST = b"D"


async def serve(reader, writer):
    """Serve a test download or echo until EOF, returning a short request marker."""
    first = await reader.read(1)
    if first == REQUEST:
        writer.write(PAYLOAD)
        await writer.drain()
        return None
    if first:
        writer.write(first)
    marker = first
    while chunk := await reader.read(65536):
        marker = (marker + chunk)[:32]
        writer.write(chunk)
        await writer.drain()
    return marker


async def download(link):
    reader, writer = link
    start = time.monotonic()
    writer.write(REQUEST)
    await writer.drain()
    writer.write_eof()
    if await reader.readexactly(len(PAYLOAD)) != PAYLOAD or await reader.read(1):
        raise RuntimeError("download mismatch")
    return time.monotonic() - start


async def ping(link):
    reader, writer = link
    data = b"E" + os.urandom(127)
    start = time.monotonic()
    writer.write(data)
    await writer.drain()
    if await reader.readexactly(len(data)) != data:
        raise RuntimeError("interactive echo mismatch")
    return (time.monotonic() - start) * 1000


def summary(samples):
    if not samples:
        raise RuntimeError("no measurements")
    ordered = sorted(samples)
    return dict(samples=len(ordered), median_ms=round(statistics.median(ordered), 2),
                p95_ms=round(ordered[math.ceil(.95 * len(ordered)) - 1], 2),
                over_200_ms=sum(v > 200 for v in ordered))


async def trial(address):
    # Open the batch together. Keep the same interactive streams in both phases.
    links = []
    task = None
    try:
        for _ in range(8):
            links.append(await asyncio.open_connection(*address))
        probes = links[1:]

        async def sample():
            return await asyncio.gather(*(ping(link) for link in probes))

        await sample()
        quiet = []
        for _ in range(16):
            quiet.extend(await sample())
            await asyncio.sleep(.04)
        task = asyncio.create_task(download(links[0]))
        await asyncio.sleep(0)
        busy = []
        while not task.done():
            busy.extend(await sample())
            await asyncio.sleep(.04)
        elapsed = await task
        solo = await asyncio.open_connection(*address)
        links.append(solo)
        alone = await download(solo)
        return dict(quiet=summary(quiet), busy=summary(busy), download_bytes=len(PAYLOAD),
                    mixed_s=round(elapsed, 4), solo_s=round(alone, 4))
    finally:
        if task is not None and not task.done():
            task.cancel()
        for _, writer in links:
            writer.close()
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        await asyncio.gather(*(writer.wait_closed() for _, writer in links))


def export(serial, destination, wide=False):
    """Export only numeric measurement fields from a complete mixed trial."""
    rows = []
    order = (4, 8, 8, 4, 8, 4, 4, 8) if wide else (1, 4, 4, 1, 4, 1, 1, 4)
    for line in serial.splitlines():
        if not line.startswith("LOSS_RESULT "):
            continue
        data = json.loads(line.removeprefix("LOSS_RESULT "))
        index = len(rows)
        if index >= len(order) or data["trial"] != index or data["pool"] != order[index]:
            raise ValueError("unexpected mixed trial order")
        row = {k: data[k] for k in ("trial", "pool", "download_bytes", "mixed_s", "solo_s")}
        row["session_cap"] = 8 if wide else 4
        for phase in ("quiet", "busy"):
            for name in ("samples", "median_ms", "p95_ms", "over_200_ms"):
                row[phase + "_" + name] = data[phase][name]
        if not all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in row.values()):
            raise ValueError("invalid numeric field")
        if (row["download_bytes"] != len(PAYLOAD) or not row["mixed_s"] or not row["solo_s"]
                or row["quiet_samples"] != 112 or row["busy_samples"] < 7 or row["busy_samples"] % 7):
            raise ValueError("invalid mixed measurement")
        for phase in ("quiet", "busy"):
            if (row[phase + "_median_ms"] > row[phase + "_p95_ms"]
                    or row[phase + "_over_200_ms"] > row[phase + "_samples"]):
                raise ValueError("inconsistent latency summary")
        rows.append(row)
    if len(rows) not in (4, 8) or "LOSS_COMPLETE" not in serial or "TEST_RESULT=0" not in serial:
        raise ValueError("incomplete guest run")
    with destination.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
