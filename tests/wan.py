"""Run inside the private network namespace prepared by wan.sh."""
import asyncio as a
import statistics
import sys
import time

import lab

HUB = "127.0.0.1:18443"
PAYLOAD = bytes(range(256)) * 2048


async def serve(reader, writer):
    try:
        count = (await reader.readexactly(1))[0]
        for _ in range(count):
            writer.write(PAYLOAD)
            await writer.drain()
    finally:
        writer.close()


async def download(count):
    start = time.perf_counter()
    reader, writer = await a.open_connection(lab.HOST, lab.USER)
    try:
        writer.write(bytes([count]))
        for _ in range(count):
            if await reader.readexactly(len(PAYLOAD)) != PAYLOAD:
                raise ValueError("corrupt response")
        elapsed = (time.perf_counter() - start) * 1000
        if await reader.read(1):
            raise ValueError("extra data")
        return round(elapsed, 1)
    finally:
        writer.close()


async def trial(binary, pool, users):
    lab.BIN = binary
    server = lab.start("server", hub=HUB, version="2", sessions=pool)
    try:
        await a.sleep(.2)
        client = lab.start("client", hub=HUB, version="2", sessions=pool, pool=pool)
        try:
            await a.sleep(2)
            await a.wait_for(a.gather(*(download(4) for _ in range(pool))), 240)
            samples = []
            for i in range(7):
                batch = a.gather(*(download(1) for _ in range(users)))
                samples.extend(await a.wait_for(batch, 240))
                print("round", i + 1, samples[-users:], flush=True)
            print(binary, "ms", samples, "median", statistics.median(samples), flush=True)
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


async def main():
    pool, users = int(sys.argv[2]), int(sys.argv[3])
    if min(pool, users) < 1:
        raise ValueError("pool and users must be positive")
    async with await a.start_server(serve, lab.HOST, lab.TARGET):
        await trial(sys.argv[1], pool, users)


if __name__ == "__main__":
    a.run(main())
