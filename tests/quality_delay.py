"""Compare echo goodput and interactive RTT on a delayed, lossless loopback path."""
import asyncio as a
import json
import statistics
import sys
from time import perf_counter

import lab
from quality_ab import bulk


async def sample(binary, protocol, turn):
    lab.BIN = binary
    route = lab.Route()
    route.propagation = .020
    async with await a.start_server(route.accept, lab.HOST, lab.FIRST, backlog=256):
        peers = []
        try:
            peers.append(lab.start("server", protocol=protocol, manual_tuning=False))
            peers.append(lab.start("client", protocol=protocol, manual_tuning=False,
                                   hub=f"{lab.HOST}:{lab.FIRST}"))
            await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                               and lab.status()["current_carriers"] >= 16)
            await lab.ready("delayed")
            await bulk()
            r, w = await a.open_connection(lab.HOST, lab.USER)
            rates, timings = [], []
            try:
                w.write(b"x")
                await w.drain()
                await lab.expect_echo(r, b"x")

                async def load():
                    for _ in range(3):
                        start = perf_counter()
                        await a.gather(*(bulk(i) for i in range(4)))
                        rates.append(32 * 2**20 * 8 / (perf_counter() - start) / 1e6)

                async def ping():
                    while len(rates) < 3:
                        start = perf_counter()
                        w.write(b"x")
                        await w.drain()
                        await lab.expect_echo(r, b"x")
                        timings.append((perf_counter() - start) * 1000)

                await a.gather(load(), ping())
                print("DELAY", json.dumps(dict(binary=binary, protocol=protocol, turn=turn,
                      rates=rates, mbps=statistics.median(rates), pings=len(timings),
                      loaded_ms=statistics.median(timings))), flush=True)
            finally:
                w.close()
        finally:
            try:
                route.cut()
                await a.wait_for(lab.wait_for(lambda: not route.links), 5)
            finally:
                await a.gather(*(lab.stop(p) for p in peers))


async def main():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET, backlog=512):
        for protocol in ("wsmux", "wssmux"):
            for turn in range(2):
                for binary in sys.argv[1:][::(-1 if turn else 1)]:
                    await a.wait_for(sample(binary, protocol, turn), 60)


if __name__ == "__main__":
    a.run(main())
