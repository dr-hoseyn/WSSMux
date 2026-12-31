"""Interleave identical 32 MiB samples on two or three already warm WSMux tunnels."""
import asyncio as a
import json
from itertools import permutations
import statistics
import sys
from time import perf_counter

import lab
from quality_ab import bulk


async def compare():
    ports = [(lab.HUB, lab.USER), (lab.FIRST, lab.SECOND), (lab.V4, lab.DEAD)]
    peers = []
    data = {b: [] for b in sys.argv[1:]}
    if len(data) != len(sys.argv)-1 or len(data) not in (2, 3):
        raise ValueError("provide two or three distinct binaries")
    orders = list(permutations(range(len(data))))
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET, backlog=512):
        try:
            for i, b in enumerate(data):
                hub, lab.USER = ports[i]
                for role in ("server", "client"):
                    peers.append(lab.start(role, binary=b, manual_tuning=False,
                                           protocol="wsmux", hub=f"{lab.HOST}:{hub}",
                                           instance=f"warm{i}{role}"))
                await lab.ready("warm")
            await a.sleep(2)
            for k in range(52):
                for i in orders[k % len(orders)]:
                    lab.USER = ports[i][1]
                    start = perf_counter()
                    await a.gather(*(bulk(i) for i in range(4)))
                    rate = 32 * 2**20 * 8 / (perf_counter() - start) / 1e6
                    if k >= 4:
                        data[sys.argv[1+i]].append(rate)
            for b, rates in data.items():
                print("WARM", json.dumps(dict(binary=b, median=statistics.median(rates),
                      mean=statistics.mean(rates), rates=rates)), flush=True)
        finally:
            await a.gather(*(lab.stop(p) for p in peers))


if __name__ == "__main__":
    a.run(a.wait_for(compare(), 150))
