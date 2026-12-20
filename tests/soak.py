"""Loopback endurance test. Generate fixtures and build wssmux before running."""
import argparse
import asyncio
import csv
from contextlib import nullcontext
from pathlib import Path
import json
import os
import subprocess
import time

import lab


def snapshot(role):
    return json.loads((lab.ROOT / (role + ".json")).read_text())


def record(data, processes, phase, start, rounds):
    if data is None:
        return
    writer = csv.writer(data)
    for role, proc in zip(("server", "client"), processes):
        snap = snapshot(role)
        if proc.poll() is not None or snap["pid"] != proc.pid:
            raise RuntimeError(f"{role} exited or changed ownership")
        cpu = handles = threads = None
        rss = snap["rss_kib"]
        if Path(f"/proc/{proc.pid}/stat").is_file():
            cpu, size, handles, threads = lab.sample(proc)
            rss = size // 1024
        writer.writerow([round(time.monotonic() - start, 3), phase, rounds, role,
                         rss, cpu, handles, threads, snap["connections"], snap["streams"],
                         snap["sent"], snap["received"], snap["reconnects"],
                         snap["backend_failed"], snap["user_rejected"]])
    data.flush()


async def exercise(count, seconds, data=None):
    async with await asyncio.start_server(lab.echo, lab.HOST, lab.TARGET, backlog=count):
        processes = []
        writers = []
        try:
            processes.append(lab.start("server"))
            processes.append(lab.start("client"))
            await lab.ready("soak")
            links = []
            for _ in range(count):
                reader, writer = await asyncio.wait_for(asyncio.open_connection(lab.HOST, lab.USER), 10)
                links.append((reader, writer))
                writers.append(writer)

            async def ping(link):
                reader, writer = link
                payload = os.urandom(8192)
                writer.write(payload)
                await writer.drain()
                if await reader.readexactly(len(payload)) != payload:
                    raise RuntimeError("echo mismatch")

            async def batch():
                await asyncio.gather(*(ping(link) for link in links), lab.transfer(32768))

            await asyncio.wait_for(batch(), 20)
            await lab.wait_for(lambda: lab.status()["connections"] == count)
            start = time.monotonic()
            rounds = 0
            if data is not None:
                csv.writer(data).writerow(["elapsed_s", "phase", "rounds", "role",
                    "rss_kib", "cpu_s", "fds", "threads", "connections", "streams",
                    "sent", "received", "reconnects", "backend_failed", "user_rejected"])
            record(data, processes, "warm", start, rounds)
            sample_at = start + 5
            while time.monotonic() - start < seconds:
                await asyncio.wait_for(batch(), 15)
                rounds += 1
                if data is not None and time.monotonic() >= sample_at:
                    record(data, processes, "load", start, rounds)
                    sample_at = time.monotonic() + 5
                if rounds % 20 == 0:
                    print("elapsed", round(time.monotonic() - start, 2), "rounds", rounds, flush=True)
                await asyncio.sleep(0.5)

            for writer in writers:
                writer.close()
            await asyncio.wait_for(asyncio.gather(*(writer.wait_closed() for writer in writers)), 15)
            for role in ("client", "server"):
                def idle():
                    current = snapshot(role)
                    return current["connections"] == 0 and current["streams"] == 0
                await lab.wait_for(idle)
                snap = snapshot(role)
                for key in ("reconnects", "user_rejected", "backend_failed", "target_denied", "streams"):
                    if snap[key]:
                        raise RuntimeError(f"{role} {key}={snap[key]}")
            record(data, processes, "idle", start, rounds)
            print(json.dumps(dict(connections=count, rounds=rounds,
                                  verified_bytes=rounds * (8192 * count + 32768),
                                  elapsed_s=round(time.monotonic() - start, 2))))
        finally:
            for writer in writers:
                writer.close()
            for proc in reversed(processes):
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--connections", type=int, default=64)
    parser.add_argument("--seconds", type=int, default=90)
    parser.add_argument("--samples", type=Path, help="create a CSV of process counters (resource fields require Linux procfs)")
    args = parser.parse_args()
    if not 1 <= args.connections <= 1024 or args.seconds < 1:
        parser.error("use 1..1024 connections and a positive duration")
    with (args.samples.open("x", newline="", encoding="utf-8") if args.samples else nullcontext()) as data:
        asyncio.run(exercise(args.connections, args.seconds, data))
