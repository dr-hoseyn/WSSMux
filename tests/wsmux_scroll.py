"""Loopback WSMux soak with a persistent flow, short requests and bursts.
Run from the checkout after cargo build --locked. Python 3.11+.
"""

import argparse
import asyncio as a
import json
import os
import shutil
import tempfile
import time
from contextlib import AsyncExitStack
from pathlib import Path


async def run(lab, duration, delay):
    route = lab.Route()
    route.delay = delay / 1000
    async with AsyncExitStack() as stack:
        for handler, port in [(lab.echo, lab.TARGET), (route.accept, lab.FIRST)]:
            await stack.enter_async_context(
                await a.start_server(handler, lab.HOST, port)
            )
        common = {"protocol": "wsmux", "manual_tuning": False, "dial": 10}
        server = lab.start("server", **common)
        stack.push_async_callback(lab.stop, server)
        await a.sleep(0.4)
        client = lab.start(
            "client",
            hub=f"{lab.HOST}:{lab.FIRST}",
            health=True,
            interval=5,
            probe_timeout=3,
            **common,
        )
        stack.push_async_callback(lab.stop, client)
        await lab.wait_for(lambda: len(route.links) >= 25)
        reader, writer = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(writer.close)
        start = time.monotonic()
        results = {}

        async def sample(label, size, interval, persistent=False):
            timings = []
            windows = []
            while time.monotonic() - start < duration:
                before = time.monotonic()
                async with a.timeout(12):
                    if persistent:
                        payload = os.urandom(size)
                        writer.write(payload)
                        await writer.drain()
                        await lab.expect_echo(reader, payload)
                    else:
                        await lab.transfer(size)
                elapsed = time.monotonic() - before
                timings.append(elapsed)
                # Attribute the full latency to the minute the request began.
                minute = int((before - start) // 60)
                if not windows or windows[-1]["minute"] != minute:
                    if windows:
                        print("window", label, json.dumps(windows[-1]), flush=True)
                    windows.append(
                        {"minute": minute, "count": 0, "max_ms": 0, "over_500ms": 0}
                    )
                window = windows[-1]
                window["count"] += 1
                window["max_ms"] = max(window["max_ms"], round(elapsed * 1000, 1))
                window["over_500ms"] += int(elapsed >= 0.5)
                if elapsed >= 0.75:
                    print(
                        "slow",
                        label,
                        round(before - start, 3),
                        round(elapsed, 3),
                        flush=True,
                    )
                await a.sleep(max(0, interval - elapsed))
            timings.sort()
            results[label] = {
                "count": len(timings),
                "windows": windows,
                "p99_ms": round(1000 * timings[int(0.99 * len(timings))], 1),
                "max_ms": round(1000 * timings[-1], 1),
                "over_750ms": sum(t >= 0.75 for t in timings),
            }

        async with a.TaskGroup() as tasks:
            tasks.create_task(sample("persistent", 1024, 0.25, True))
            tasks.create_task(sample("short", 4096, 1))
            tasks.create_task(sample("burst", 262144, 2))
        for role in ["server", "client"]:
            status = json.loads((lab.ROOT / (role + ".json")).read_bytes())
            results[role] = {
                k: status[k]
                for k in (
                    "reconnects",
                    "carrier_resumes",
                    "resume_failures",
                    "replay_stalls",
                    "slow_carrier_writes",
                    "slow_probe_recoveries",
                    "slow_ack_recoveries",
                    "switches",
                )
            }
        print(
            json.dumps(
                {"seconds": duration, "proxy_delay_ms": delay, "results": results},
                indent=2,
            ),
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=390)
    parser.add_argument("--delay-ms", type=int, default=10)
    args = parser.parse_args()
    if args.seconds < 2 or args.delay_ms < 0:
        parser.error("Use at least two seconds and a nonnegative delay")
    root = Path.cwd()
    binary = Path(
        os.getenv(
            "WSSMUX_BIN",
            "target/debug/wssmux.exe" if os.name == "nt" else "target/debug/wssmux",
        )
    ).resolve(strict=True)
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        try:
            Path("fixtures/lab-pki").mkdir(parents=True)
            shutil.copyfile(
                root / "fixtures/pki/valid.der", "fixtures/lab-pki/valid.der"
            )
            import lab

            lab.BIN = str(binary)
            a.run(run(lab, args.seconds, args.delay_ms))
        finally:
            os.chdir(root)
