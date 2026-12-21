"""Run only on an isolated Linux runner with fresh lab fixtures."""
import asyncio as a
from contextlib import AsyncExitStack
from pathlib import Path
import json
import os
import statistics
import time

import lab

now = time.monotonic
payload = os.urandom(512 * 1024)


def addr(port):
    return f"{lab.HOST}:{port}"


def resources(peers):
    cpu = rss = 0
    for p in peers:
        stat = Path(f"/proc/{p.pid}/stat").read_text().split()
        cpu += int(stat[13]) + int(stat[14])
        rss += int(stat[23]) * os.sysconf('SC_PAGE_SIZE')
    return cpu / os.sysconf('SC_CLK_TCK'), rss / 1048576


async def echo(pair, data):
    r, w = pair
    w.write(data)
    await w.drain()
    assert await r.readexactly(len(data)) == data


async def measure(port, peers, label, turn):
    users = [await a.open_connection(lab.HOST, port) for _ in range(16)]
    try:
        await a.gather(*(echo(p, b"ready") for p in users))
        await a.sleep(.2)
        samples = []
        for i in range(100):
            t = now()
            await echo(users[i % len(users)], b"x" * 64)
            samples.append(1000 * (now() - t))
        cpu, _ = resources(peers)
        t = now()
        for _ in range(3):
            await a.gather(*(echo(p, payload) for p in users))
        elapsed = now() - t
        after, rss = resources(peers)
        result = {
            "label": label, "turn": turn,
            "Mbps": round(8 * len(payload) * len(users) * 3 / elapsed / 1e6, 2),
            "p50": round(statistics.median(samples), 3),
            "p95": round(sorted(samples)[94], 3),
            "cpu_s": round(after - cpu, 3),
            "rss_MiB": round(rss, 2),
        }
        print("MEASURE", json.dumps(result), flush=True)
    finally:
        for _, w in users:
            w.close()


class Link:
    """One shared 8 MiB/s budget in each direction per address."""
    def __init__(self):
        self.until = [0., 0.]
        self.silent = False

    async def accept(self, reader, writer):
        r, w = await a.open_connection(lab.HOST, lab.HUB)

        async def pump(src, dst, direction):
            while data := await src.read(65536):
                if self.silent:
                    continue
                self.until[direction] = max(now(), self.until[direction]) + len(data) / 8388608
                await a.sleep(self.until[direction] - now())
                dst.write(data)
                await dst.drain()

        tasks = [a.create_task(pump(reader, w, 0)), a.create_task(pump(r, writer, 1))]
        try:
            await a.wait(tasks, return_when=a.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await a.gather(*tasks, return_exceptions=True)
            w.close()
            writer.close()


async def native(label, turn, silence=None):
    async with AsyncExitStack() as stack:
        links = [Link(), Link()]
        for link, port in zip(links, (lab.FIRST, lab.SECOND)):
            await stack.enter_async_context(await a.start_server(link.accept, lab.HOST, port))
        await stack.enter_async_context(await a.start_server(lab.echo, lab.HOST, lab.TARGET))
        server = lab.start("server", sessions=2, version="2", control_silence=silence)
        stack.push_async_callback(lab.stop, server)
        await lab.wait_for(lambda: (lab.ROOT / "server.json").exists())
        client = lab.start("client", sessions=2, pool=2, version="2", control_silence=silence,
                           hub=addr(lab.FIRST), backups=[addr(lab.SECOND)],
                           spread_routes=label == "spread")
        stack.push_async_callback(lab.stop, client)
        await lab.wait_for(lambda: (lab.ROOT / "client.json").exists() and lab.status()["carriers"] == 2)
        if silence is not None:
            await a.sleep(3)
            links[0].silent = True
            start = now()
            await lab.wait_for(lambda: lab.status()["reconnects"] > 0)
            print("RECONNECT", silence, turn, round(now() - start, 2), flush=True)
        else:
            await measure(lab.USER, [client, server], label, turn)


async def main():
    for turn in range(3):
        for label in (["ordered", "spread"] if turn != 1 else ["spread", "ordered"]):
            await native(label, turn)
    for turn in range(3):
        for silence in (12, 8):
            await native("ordered", turn, silence)


if __name__ == "__main__":
    a.run(a.wait_for(main(), 300))
