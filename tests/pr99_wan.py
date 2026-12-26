"""Paired PR 99 WAN benchmark, invoked in an isolated netem namespace."""
import asyncio
import hashlib
import json
import sys
import time

import lab

HUB = "127.0.0.1:18443"
BULK = hashlib.shake_256(b"WSSMux PR 99 WAN bulk").digest(1024 * 1024)
SHORT = hashlib.shake_256(b"WSSMux PR 99 WAN short").digest(64)
REQUEST_TIMEOUT = 75


async def backend(reader, writer):
    try:
        which = await reader.readexactly(1)
        writer.write(BULK if which == b"B" else SHORT)
        await writer.drain()
    except (OSError, EOFError):
        pass
    finally:
        writer.close()


async def request(which, expected):
    start = time.monotonic()
    writer = None
    try:
        async with asyncio.timeout(REQUEST_TIMEOUT):
            reader, writer = await asyncio.open_connection(lab.HOST, lab.USER)
            writer.write(which)
            data = await reader.readexactly(len(expected))
            if data != expected:
                raise ValueError("corrupt payload")
            ms = (time.monotonic() - start) * 1000
            if await reader.read(1):
                raise ValueError("extra payload")
            return {"ms": ms}
    except (OSError, EOFError, ValueError) as error:
        return {"error": type(error).__name__}
    finally:
        if writer is not None:
            writer.close()


def snapshot(role):
    path = lab.ROOT / (role + ".json")
    return json.loads(path.read_text()) if path.exists() else {}


async def wait_ready(pool):
    async with asyncio.timeout(45):
        while min(snapshot(role).get("current_carriers", 0)
                  for role in ("server", "client")) < pool:
            await asyncio.sleep(.05)


async def measure():
    async def bulk_batch():
        start = time.monotonic()
        downloads = await asyncio.gather(*(request(b"B", BULK) for _ in range(4)))
        elapsed = time.monotonic() - start
        return downloads, elapsed

    async def short_request(index):
        await asyncio.sleep(.05 + index * .15)
        return await request(b"S", SHORT)

    (bulk, seconds), short = await asyncio.gather(
        bulk_batch(), asyncio.gather(*(short_request(i) for i in range(12)))
    )
    good_bytes = sum("ms" in item for item in bulk) * len(BULK)
    return dict(mbps=good_bytes * 8 / seconds / 1e6, seconds=seconds,
                bulk=bulk, short=short, good_bytes=good_bytes)


async def main(binary, pool, loss, seed, arm):
    config = dict(binary=binary, hub=HUB, sessions=8, version="2", dial=5,
                  lossy_wan=True, carrier_congestion="cubic")
    row = dict(arm=arm, pool=pool, loss=loss, seed=seed)
    async with await asyncio.start_server(backend, lab.HOST, lab.TARGET):
        server = lab.start("server", **config)
        try:
            client = lab.start("client", pool=pool, **config)
            try:
                try:
                    await wait_ready(pool)
                except TimeoutError:
                    row.update(startup_timeout=True)
                else:
                    row.update(await measure())
                    await asyncio.sleep(.3)
                state = snapshot("server")
                row.update({name: state.get(name) for name in
                            ("current_carriers", "striped", "carrier_resumes", "resume_failures")})
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)
    print("PR99", json.dumps(row), flush=True)


if __name__ == "__main__":
    binary, pool, loss, seed, arm = sys.argv[1:]
    asyncio.run(main(binary, int(pool), int(loss), int(seed), arm))
