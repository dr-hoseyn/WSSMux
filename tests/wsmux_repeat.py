"""Drop the active WSMux uplink four times without closing its TCP socket."""

import asyncio as a
import os
import shutil
import sys
import tempfile
import time
from contextlib import AsyncExitStack
from pathlib import Path


async def run(lab, replay_only):
    route = lab.Route()
    seen = {}
    failed = set()
    opens = 0

    class Meter:
        def __init__(self, source):
            self.source = source

        async def read(self, n):
            while data := await self.source.read(n):
                if self not in failed:
                    seen[self] = seen.get(self, 0) + len(data)
                    return data
            return b""

    async def proxy(reader, writer):
        await route.accept(Meter(reader), writer)

    async def backend(reader, writer):
        nonlocal opens
        opens += 1
        await lab.echo(reader, writer)

    async def exchange(pair, size):
        reader, writer = pair
        body = os.urandom(size)
        t = time.perf_counter()
        writer.write(body)
        await writer.drain()
        await lab.expect_echo(reader, body)
        return round((time.perf_counter() - t) * 1000, 2)

    async with AsyncExitStack() as stack:
        for handler, port in [(proxy, lab.FIRST), (backend, lab.TARGET)]:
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
        pair = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(pair[1].close)
        await exchange(pair, 2048)
        await a.sleep(1.3)
        initial = lab.status()
        elapsed = []
        count = 2 if replay_only else 4
        for i in range(count):
            if not replay_only or i == 0:
                seen.clear()
                await exchange(pair, 2048)
            lane = max(seen, key=seen.get)
            assert seen[lane] >= 2048 and lane not in failed
            failed.add(lane)
            seen.clear()
            elapsed.append(await exchange(pair, 8192))
            # Verify delivery on the new socket beyond the replay tail.
            if not replay_only:
                await exchange(pair, 2048)
            await a.sleep(1.4)
        await a.sleep(1)
        end = lab.status()
        # A status update may lag the verified echo. Keep the same timing
        # criteria and reject extra resumes immediately.
        expected = initial["carrier_resumes"] + count
        if end["carrier_resumes"] < expected:
            async with a.timeout(4):
                await lab.wait_for(lambda: lab.status()["carrier_resumes"] >= expected)
            end = lab.status()
        print(
            "resume counters",
            initial["carrier_resumes"],
            end["carrier_resumes"],
            flush=True,
        )
        print("replay only" if replay_only else "recovery ms", elapsed, flush=True)
        assert opens == 1
        assert end["carrier_resumes"] - initial["carrier_resumes"] == count
        for key in ("reconnects", "switches", "replay_stalls", "resume_failures"):
            assert end[key] == initial[key], key
        if replay_only:
            # Receiving only the already queued reply after a rejoin
            # must not earn another expedited attempt.
            assert elapsed[1] >= 700, elapsed
            return
        # The first three qualify for fast repair. The fourth must
        # take the ordinary path when still in the ten-second window.
        assert max(elapsed[:3]) < 900, elapsed
        assert elapsed[3] >= 700, elapsed


if __name__ == "__main__":
    root = Path.cwd()
    sys.path.insert(0, str(root / "tests"))
    binary = Path(os.environ["WSSMUX_BIN"]).resolve(strict=True)
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        try:
            Path("fixtures/lab-pki").mkdir(parents=True)
            shutil.copyfile(
                root / "fixtures/pki/valid.der", "fixtures/lab-pki/valid.der"
            )
            import lab

            lab.BIN = str(binary)
            for replay_only in [False, True]:
                a.run(a.wait_for(run(lab, replay_only), 60))
        finally:
            os.chdir(root)
