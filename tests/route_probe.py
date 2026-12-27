"""Measure TCP echo routes using only the Python standard library."""
import argparse
import asyncio
import json
import math
import time

CHUNK = b"x" * 32768


async def echo(reader, writer):
    try:
        while data := await reader.read(len(CHUNK)):
            writer.write(data)
            await writer.drain()
    except ConnectionError:
        pass
    finally:
        writer.close()


async def exchange(reader, writer, payload):
    writer.write(payload)
    await writer.drain()
    if await reader.readexactly(len(payload)) != payload:
        raise ValueError("unexpected echo response")


async def probe(host, port):
    reader, writer = await asyncio.open_connection(host, port)
    try:
        await exchange(reader, writer, b"ping")
    finally:
        writer.close()


async def measure(host, port, connections, seconds, timeout):
    received = failures = 0
    samples = []
    last_success = None
    longest_gap = 0
    end = time.perf_counter() + seconds

    async def bulk():
        nonlocal received, failures
        while True:
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(host, port), timeout)
                try:
                    while True:
                        await asyncio.wait_for(exchange(reader, writer, CHUNK), timeout)
                        received += len(CHUNK)
                finally:
                    writer.close()
            except (OSError, EOFError, asyncio.TimeoutError):
                failures += 1
                await asyncio.sleep(.2)

    tasks = [asyncio.create_task(bulk()) for _ in range(connections)]
    try:
        while end - time.perf_counter() > .02:
            start = time.perf_counter()
            if start >= end:
                break
            try:
                await asyncio.wait_for(probe(host, port), min(timeout, end - start))
            except (OSError, EOFError, asyncio.TimeoutError):
                if end - start >= timeout or time.perf_counter() < end - .02:
                    failures += 1
            else:
                now = time.perf_counter()
                samples.append((now - start) * 1000)
                if last_success is not None:
                    longest_gap = max(longest_gap, now - last_success)
                last_success = now
            await asyncio.sleep(max(0, min(.1, end - time.perf_counter())))
        for task in tasks:
            if task.done():
                task.result()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    samples.sort()
    return dict(connections=connections, echo_MiB_s=round(received / seconds / 2**20, 3),
                probes=len(samples), failures=failures,
                open_echo_p99_ms=round(samples[math.ceil(.99 * len(samples)) - 1], 2)
                if samples else None,
                max_success_gap_s=round(longest_gap, 3) if len(samples) >= 2 else None)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host")
    parser.add_argument("port", type=int)
    parser.add_argument("--serve", action="store_true")
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--timeout", type=int, default=3)
    parser.add_argument("--connections", type=int, nargs="+", default=[0, 1, 8])
    args = parser.parse_args()
    if min(args.seconds, args.timeout) < 1 or min(args.connections) < 0:
        parser.error("use positive seconds and timeout, and nonnegative connections")
    if args.serve:
        async with await asyncio.start_server(echo, args.host, args.port) as server:
            await server.serve_forever()
    else:
        for count in args.connections:
            print(json.dumps(await measure(args.host, args.port, count,
                                           args.seconds, args.timeout)), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
