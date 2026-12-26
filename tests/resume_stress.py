"""Linux loopback, with optional netem on the hub port only."""
import asyncio as a
import json
import os
import statistics
import sys
import time
from contextlib import asynccontextmanager

import lab


async def echo(pair, payload):
    reader, writer = pair
    writer.write(payload)
    await writer.drain()
    assert await reader.readexactly(len(payload)) == payload


@asynccontextmanager
async def peers(hub, backups=(), pool=1, protocol="wssmux"):
    server = lab.start("server", hub=f"{lab.HOST}:{lab.HUB}", sessions=pool, version="2",
                       protocol=protocol)
    try:
        await lab.wait_for(lambda: (lab.ROOT / "server.json").exists())
        client = lab.start("client", hub=hub, backups=backups, sessions=pool, pool=pool, version="2",
                           protocol=protocol)
        try:
            await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                               and lab.status()["carriers"] == pool)
            yield
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


async def wan(protocol):
    lab.HUB = 18443
    routes = lab.Route(), lab.Route()
    opened = 0

    async def backend(reader, writer):
        nonlocal opened
        opened += 1
        await lab.echo(reader, writer)

    async with await a.start_server(backend, lab.HOST, lab.TARGET), \
               await a.start_server(routes[0].accept, lab.HOST, lab.FIRST), \
               await a.start_server(routes[1].accept, lab.HOST, lab.SECOND), \
               peers(f"{lab.HOST}:{lab.FIRST}", [f"{lab.HOST}:{lab.SECOND}"], protocol=protocol):
        control = routes[0].links[0]
        pair = await a.open_connection(lab.HOST, lab.USER)
        try:
            await echo(pair, b"ready")
            print("READY", flush=True)
            assert await a.to_thread(sys.stdin.readline) == "go\n"
            samples = []
            for i in range(6):
                t = time.monotonic()
                await echo(pair, i.to_bytes(8, "big"))
                samples.append(round((time.monotonic() - t) * 1000, 1))
            # Give low loss profiles enough packets to exercise retransmission.
            payload = os.urandom(1048576 if int(sys.argv[2]) <= 2 else 262144)
            t = time.monotonic()
            await echo(pair, payload)
            elapsed = time.monotonic() - t
            before = lab.status()["carrier_resumes"]
            switches = []
            for i in range(3):
                old, new = routes[i % 2], routes[1 - i % 2]
                data, = [link for link in old.links if link is not control]
                old.open = False
                t = time.monotonic()
                pending = a.create_task(echo(pair, os.urandom(8192)))
                await a.sleep(.01)
                data.transport.abort()
                await a.wait_for(pending, 40)
                switches.append(round(time.monotonic() - t, 3))
                old.open = True
                assert any(link is not control for link in new.links)
                assert opened == 1
            await lab.transfer(4096)
            await lab.wait_for(lambda: lab.status()["carrier_resumes"] >= before + 3)
            status = lab.status()
            print("WAN", json.dumps(dict(rtt_ms=statistics.median(samples),
                  max_ms=max(samples), bulk_s=round(elapsed, 3),
                  bytes=len(payload), switches_s=switches, before=before,
                  resumes=status["carrier_resumes"], failures=status["resume_failures"],
                  reconnects=status["reconnects"])), flush=True)
            assert status["resume_failures"] == 0
        finally:
            pair[1].close()


def resources():
    result = {}
    for role in ("client", "server"):
        status = json.loads((lab.ROOT / f"{role}.json").read_text())
        result[role] = {key: status[key] for key in ("cpu_ticks", "rss_kib", "fd_open")}
    return result


async def load(users):
    routes = lab.Route(), lab.Route()
    opened = 0

    async def backend(reader, writer):
        nonlocal opened
        opened += 1
        await lab.echo(reader, writer)

    async with await a.start_server(backend, lab.HOST, lab.TARGET, backlog=2048), \
               await a.start_server(routes[0].accept, lab.HOST, lab.FIRST), \
               await a.start_server(routes[1].accept, lab.HOST, lab.SECOND), \
               peers(f"{lab.HOST}:{lab.FIRST}", [f"{lab.HOST}:{lab.SECOND}"], 4):
        pairs = []
        control = routes[0].links[0]
        try:
            start = time.monotonic()
            for _ in range(0, users, 50):
                batch = await a.gather(*(a.open_connection(lab.HOST, lab.USER) for _ in range(50)))
                pairs.extend(batch)
                await a.gather(*(echo(p, b"open") for p in batch))
            await lab.wait_for(lambda: lab.status()["connections"] == users)
            print("CONNECTED", users, round(time.monotonic() - start, 3), flush=True)
            print("RESOURCES connected", users, json.dumps(resources()), flush=True)
            for i in range(10):
                old, new = routes[i % 2], routes[1 - i % 2]
                links = [link for link in old.links if link is not control]
                assert len(links) == 4
                old.open = False
                payload = os.urandom(8192)
                t = time.monotonic()
                traffic = a.gather(*(echo(p, j.to_bytes(4, "big") + payload)
                                     for j, p in enumerate(pairs)))
                await a.sleep(0)
                for link in links:
                    link.transport.abort()
                await a.wait_for(traffic, 40)
                await lab.wait_for(lambda: len([x for x in new.links if x is not control]) == 4)
                old.open = True
                assert opened == users
                print("SWITCH", users, i + 1, round(time.monotonic() - t, 3), flush=True)
            await lab.wait_for(lambda: lab.status()["carrier_resumes"] >= 40)
            assert lab.status()["resume_failures"] == 0
            print("RESOURCES recovered", users, json.dumps(resources()), flush=True)
            print("LOAD", users, opened, lab.status()["carrier_resumes"], flush=True)
        finally:
            for _, w in pairs:
                w.close()
        await lab.wait_for(lambda: lab.status()["connections"] == lab.status()["streams"] == 0)
        await lab.transfer(65536)


async def main():
    if len(sys.argv) > 1 and sys.argv[1] == "wan":
        await a.wait_for(wan(sys.argv[3] if len(sys.argv) > 3 else "wssmux"), 180)
    else:
        for users in (100, 500, 1000):
            await a.wait_for(load(users), 240)


if __name__ == "__main__":
    a.run(main())
