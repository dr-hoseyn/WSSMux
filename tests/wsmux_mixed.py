"""WSMux loopback, one fast lane and slower peers. Run after cargo build --locked."""

import asyncio as a
import os
import shutil
import statistics
import tempfile
import time
from contextlib import AsyncExitStack
from pathlib import Path


async def run(lab, count, balanced):
    route = lab.Route()
    seen = {}
    primary = None
    started = a.Event()

    class Meter:
        def __init__(self, reader):
            self.reader = reader

        async def read(self, n):
            data = await self.reader.read(n)
            seen[self] = seen.get(self, 0) + len(data)
            if primary is not None and len(data) >= 4096:
                started.set()
            if (
                primary is not None
                and (balanced or self is not primary)
                and len(data) >= 4096
            ):
                await a.sleep(len(data) / (1024 * 1024))
            return data

    async def proxy(r, w):
        await route.accept(Meter(r), w)

    body = os.urandom(1024 * 1024)

    async def backend(r, w):
        try:
            request = await r.readexactly(1)
            w.write(body if request == b"B" else body[:2048])
            await w.drain()
        finally:
            w.close()

    async def request(bulk):
        start = time.perf_counter()
        r, w = await a.open_connection(lab.HOST, lab.USER)
        try:
            w.write(b"B" if bulk else b"S")
            await w.drain()
            w.write_eof()
            await lab.expect_echo(r, body if bulk else body[:2048])
            assert await r.read(1) == b""
            return time.perf_counter() - start
        finally:
            w.close()

    async with AsyncExitStack() as stack:
        for handler, port in [(backend, lab.TARGET), (proxy, lab.FIRST)]:
            await stack.enter_async_context(
                await a.start_server(handler, lab.HOST, port)
            )
        for role in ["server", "client"]:
            peer = lab.start(
                role,
                protocol="wsmux",
                manual_tuning=False,
                hub=f"{lab.HOST}:{lab.HUB if role == 'server' else lab.FIRST}",
                health=role == "client",
                interval=5,
                probe_timeout=3,
            )
            stack.push_async_callback(lab.stop, peer)
            await a.sleep(0.4)
        await lab.wait_for(lambda: len(route.links) >= 25)
        seen.clear()
        await request(False)
        primary = max(seen, key=seen.get)
        assert seen[primary] >= 2048
        times = []
        short = []
        solo = 0
        transition = os.getenv("CHANGE_PATHS") == "1"
        solo_runs = []
        for i in range(count):
            if transition:
                balanced = not (count // 3 <= i < 2 * count // 3)
            await a.sleep(0.08)
            seen.clear()
            started.clear()
            task = a.create_task(request(True))
            await a.wait_for(started.wait(), 5)
            short.append(await request(False))
            times.append(await task)
            solo_runs.append(seen.get(primary, 0) > 1_000_000)
            solo += int(solo_runs[-1])
            print(
                "bulk ms",
                round(times[-1] * 1000),
                "short ms",
                round(short[-1] * 1000, 2),
                "primary bytes",
                seen.get(primary, 0),
                flush=True,
            )
        print("single lane downloads", solo, flush=True)
        if os.getenv("CHECK_STRIPING") == "1":
            if transition:
                third = count // 3
                assert third >= 16, "use at least 48 downloads for path changes"
                assert not any(solo_runs[:third]), "started on one lane"
                assert sum(solo_runs[third : 2 * third]) >= third // 2, (
                    "missed slow peer"
                )
                assert not any(solo_runs[2 * third + 1 :]), "missed balanced recovery"
            elif balanced:
                assert solo == 0, "unexpected single-lane transfer on equal paths"
            else:
                assert solo >= count // 2, "slow companion kept on most transfers"
        print(
            "MiB/s",
            round(count / sum(times), 2),
            "short median ms",
            round(statistics.median(short) * 1000, 2),
            "short max ms",
            round(max(short) * 1000, 2),
            flush=True,
        )


if __name__ == "__main__":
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
            count = int(os.getenv("DOWNLOADS", "12"))
            if count < 8:
                raise ValueError("use at least eight downloads")
            a.run(a.wait_for(run(lab, count, os.getenv("BALANCED") == "1"), 5 * count))
        finally:
            os.chdir(root)
