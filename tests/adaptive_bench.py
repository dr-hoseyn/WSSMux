"""Matched mixed-traffic benchmark. Run inside a fresh Linux network namespace."""
import asyncio
import hashlib
import json
import statistics
import sys
import time

import lab
import wan

BLOCK = hashlib.shake_256(b"adaptive mixed traffic").digest(65536)
DURATION = 30


async def backend(reader, writer):
    try:
        command = await reader.readexactly(1)
        if command == b"B":
            while True:
                writer.write(BLOCK)
                await writer.drain()
        else:
            writer.write(command)
            await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass


async def trial(binary, mode):
    scheduler = mode != "baseline"
    pacing = mode == "both"
    server = lab.start("server", binary=binary, hub=wan.HUB, sessions=4, version="2",
                       load_aware=True, adaptive_scheduler=scheduler, adaptive_pacing=pacing)
    try:
        client = lab.start("client", binary=binary, hub=wan.HUB, sessions=4, pool=4,
                           version="2", adaptive_scheduler=scheduler, adaptive_pacing=pacing)
        try:
            status = lab.ROOT / "server.json"
            await lab.wait_for(lambda: status.exists() and json.loads(status.read_text())["carriers"] == 4)
            bins = [0] * DURATION
            latency = []
            start = time.monotonic() + 5
            end = start + DURATION

            async def bulk():
                reader, writer = await asyncio.open_connection(lab.HOST, lab.USER)
                try:
                    writer.write(b"B")
                    await writer.drain()
                    while time.monotonic() < end:
                        remaining = end - time.monotonic()
                        if remaining <= 0:
                            break
                        try:
                            data = await asyncio.wait_for(reader.readexactly(len(BLOCK)), remaining)
                        except TimeoutError:
                            break
                        assert data == BLOCK, "corrupt bulk payload"
                        i = int(time.monotonic() - start)
                        if start <= time.monotonic() < end and 0 <= i < DURATION:
                            bins[i] += len(data)
                finally:
                    writer.close()
                    await writer.wait_closed()

            async def short():
                while time.monotonic() < end:
                    t = time.monotonic()
                    reader, writer = await asyncio.open_connection(lab.HOST, lab.USER)
                    try:
                        writer.write(b"s")
                        assert await asyncio.wait_for(reader.readexactly(1), 12) == b"s"
                        if start <= t < end:
                            latency.append((time.monotonic() - t) * 1000)
                    finally:
                        writer.close()
                        await writer.wait_closed()
                    await asyncio.sleep(.05)

            await asyncio.wait_for(asyncio.gather(*(bulk() for _ in range(4)),
                                                  *(short() for _ in range(2))), DURATION + 18)
            rates = [n * 8 / 1e6 for n in bins]
            assert latency and sum(bins) > 0
            latency.sort()
            final = json.loads(status.read_text())
            peer = json.loads((lab.ROOT / "client.json").read_text())
            return dict(mbps=statistics.mean(rates), min_1s_mbps=min(rates),
                        variation=statistics.pstdev(rates) / statistics.mean(rates),
                        short_p99_ms=latency[min(len(latency)-1, int(len(latency)*.99))],
                        short_samples=len(latency), rates=rates,
                        tcp_samples=final.get("tcp_samples", 0)+peer.get("tcp_samples", 0),
                        peer_scores=final.get("peer_scores", 0),
                        adaptive_penalized=final.get("adaptive_penalized", 0),
                        pacing_waits=final.get("pacing_waits", 0)+peer.get("pacing_waits", 0))
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


async def main():
    binary, mode = sys.argv[1:]
    async with await asyncio.start_server(backend, lab.HOST, lab.TARGET):
        print("RESULT", mode, json.dumps(await trial(binary, mode)), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
