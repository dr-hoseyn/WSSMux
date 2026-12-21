"""One-hour TLS resume soak. Run after fixtures/generate.sh with psutil installed."""
import asyncio as a
import json
import os
import sys
import time

import psutil
import lab


async def exchange(pair, data):
    r, w = pair
    w.write(data)
    await w.drain()
    assert await r.readexactly(len(data)) == data


async def soak(seconds):
    routes = [lab.Route(), lab.Route()]
    accepted = 0

    async def backend(r, w):
        nonlocal accepted
        accepted += 1
        await lab.echo(r, w)

    async with await a.start_server(backend, lab.HOST, lab.TARGET), \
               await a.start_server(routes[0].accept, lab.HOST, lab.FIRST), \
               await a.start_server(routes[1].accept, lab.HOST, lab.SECOND):
        server = lab.start("server", sessions=1, version="2")
        pairs = []
        try:
            await lab.wait_for(lambda: (lab.ROOT / "server.json").exists())
            client = lab.start("client", sessions=1, version="2",
                               hub=f"{lab.HOST}:{lab.FIRST}", backups=[f"{lab.HOST}:{lab.SECOND}"])
            try:
                processes = [psutil.Process(p.pid) for p in (server, client)]
                await lab.wait_for(lambda: len(routes[0].links) == 2)
                control = routes[0].links[0]
                for _ in range(9):
                    pairs.append(await a.open_connection(lab.HOST, lab.USER))
                await a.gather(*(exchange(p, b"ready") for p in pairs))
                start = time.monotonic()
                cuts = rounds = short = transferred = 0
                next_sample = 0
                while True:
                    elapsed = time.monotonic() - start
                    if elapsed >= seconds:
                        break
                    cutting = elapsed >= 60 * (cuts + 1)
                    payload = os.urandom(65536 if cutting else 4096)
                    began = time.monotonic()
                    if cutting:
                        old, new = routes[cuts % 2], routes[1 - cuts % 2]
                        old.open = False
                        data, = [link for link in old.links if link is not control]
                        data.transport.abort()
                    await a.wait_for(a.gather(*(exchange(p, payload) for p in pairs[:8])), 40)
                    transferred += len(payload) * 8
                    rounds += 1
                    if cutting:
                        old.open = True
                        cuts += 1
                        print("CUT", cuts, round(time.monotonic() - began, 3), flush=True)
                    if rounds % 5 == 1:
                        await a.wait_for(lab.transfer(16384), 30)
                        short += 1
                    assert accepted == len(pairs) + short
                    if elapsed >= next_sample:
                        print("SAMPLE", json.dumps(dict(seconds=round(elapsed, 2), rounds=rounds,
                              cuts=cuts, short=short, bytes=transferred, accepted=accepted,
                              cpu_seconds=[round(sum(p.cpu_times()[:2]), 3) for p in processes],
                              rss=[p.memory_info().rss for p in processes],
                              private=[getattr(p.memory_info(), "private", None) for p in processes],
                              handles=[p.num_handles() if os.name == "nt" else p.num_fds()
                                       for p in processes])), flush=True)
                        next_sample += 60
                    await a.sleep(min(2, max(0, seconds - (time.monotonic() - start))))
                await a.wait_for(a.gather(*(exchange(p, b"final") for p in pairs)), 30)
                assert accepted == 9 + short
                print("PASS", round(time.monotonic() - start, 3), rounds, cuts, short,
                      transferred, accepted, flush=True)
            finally:
                for _, w in pairs:
                    w.close()
                await lab.stop(client)
        finally:
            await lab.stop(server)


if __name__ == "__main__":
    a.run(soak(int(sys.argv[1]) if len(sys.argv) > 1 else 3600))
