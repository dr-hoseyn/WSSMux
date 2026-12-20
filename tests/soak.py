"""Loopback endurance test. Generate fixtures and build wssmux before running."""
import argparse
import asyncio
import json
import os
import subprocess
import time

import lab


def snapshot(role):
    return json.loads((lab.ROOT / (role + ".json")).read_text())


async def exercise(count, seconds):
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
            while time.monotonic() - start < seconds:
                await asyncio.wait_for(batch(), 15)
                rounds += 1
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
    args = parser.parse_args()
    if not 1 <= args.connections <= 1024 or args.seconds < 1:
        parser.error("use 1..1024 connections and a positive duration")
    asyncio.run(exercise(args.connections, args.seconds))
