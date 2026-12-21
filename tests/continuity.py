"""Two independent WSSMux pairs, two stable socket owners, one echo service."""
import asyncio as aio
from contextlib import AsyncExitStack
import json
import os
import ssl
import subprocess
import sys

import lab

ROOT = lab.ROOT
HOST = lab.HOST
DIRECT = "--direct" in sys.argv


def addr(port):
    return f"{HOST}:{port}"


async def stop(process):
    if process.returncode is None:
        process.kill()
    await process.wait()


async def owner(stack, role, port, *options):
    identity = "valid" if role == "anchor" else "renewed"
    cert = ROOT / (identity + ".pem")
    cert.write_text(ssl.DER_cert_to_PEM_cert((ROOT / (identity + ".der")).read_bytes()))
    proc = await aio.create_subprocess_exec(
        sys.executable, "-B", "scripts/continuity.py", role, "--listen", addr(port),
        "--ca", ROOT / "root.pem", "--cert", cert, "--key", ROOT / (identity + ".key"),
        *options, stdout=subprocess.PIPE)
    stack.push_async_callback(stop, proc)
    assert (await aio.wait_for(proc.stdout.readline(), 6)).strip() == f"ready {role}".encode()
    return proc


class Pair:
    def __init__(self, stack, hub, port):
        self.stack, self.hub, self.port = stack, hub, port
        self.status = ROOT / f"client-{hub}.json"
        self.children = []
        self.proxy = lab.Route()

    async def start(self):
        if DIRECT:
            self.proxy.open = True
            if not self.children:
                listener = await aio.start_server(self.proxy.accept, HOST, self.port)
                await self.stack.enter_async_context(listener)
                self.children.append(listener)
            return
        for role in ("server", "client"):
            path = ROOT / f"{role}-{self.hub}.toml"
            status = path.with_suffix(".json")
            status.unlink(missing_ok=True)
            cfg = dict(role=role, hub=addr(self.hub), version="2", token_file=str(lab.KEY),
                       status_file=str(status), sessions=2, workers=1, log=False)
            if role == "server":
                cfg.update(cert=str(ROOT / "valid.der"), key=str(ROOT / "valid-key.der"),
                           map=[f"{addr(self.port)}={addr(lab.TARGET)}"])
            else:
                cfg.update(ca=str(ROOT / "root.der"), name="test.local",
                           allow=[addr(lab.TARGET)], pool=2, health=False)
            path.write_text("".join(f"{k} = {json.dumps(v)}\n" for k, v in cfg.items()))
            process = await aio.create_subprocess_exec(lab.BIN, role, "--config", path)
            self.stack.push_async_callback(stop, process)
            self.children.append(process)
        await lab.wait_for(lambda: self.status.exists() and json.loads(
            self.status.read_text())["carriers"] == 2)

    def busy(self):
        if DIRECT:
            return bool(self.proxy.links)
        return json.loads(self.status.read_text())["connections"] > 0

    async def kill(self):
        if DIRECT:
            self.proxy.cut()
        else:
            await aio.gather(*(stop(p) for p in self.children))
            self.children.clear()


async def exchange(pair, n):
    reader, writer = pair
    data = os.urandom(n)
    writer.write(data)
    await writer.drain()
    assert await reader.readexactly(n) == data


async def test(lanes):
    accepted = 0

    async def backend(reader, writer):
        nonlocal accepted
        accepted += 1
        try:
            while data := await reader.read(16384):
                writer.write(data)
                await writer.drain()
                await aio.sleep(.001)
            writer.write(b"tail")
            await writer.drain()
        finally:
            writer.close()

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await aio.start_server(backend, HOST, lab.V4))
        await owner(stack, "anchor", lab.TARGET, "--target", addr(lab.V4))
        left = Pair(stack, lab.HUB, lab.FIRST)
        right = Pair(stack, lab.DEAD, lab.SECOND)
        await left.start()
        await right.start()
        await owner(stack, "gateway", lab.USER, "--route", addr(lab.FIRST), "--route",
                    addr(lab.SECOND), "--lanes", str(lanes), "--name", "test.local")
        users = [await aio.open_connection(HOST, lab.USER) for _ in range(2)]
        for _, writer in users:
            stack.callback(writer.close)
        await aio.gather(*(exchange(p, 32769) for p in users))
        await lab.wait_for(lambda: left.busy() and right.busy())
        traffic = aio.gather(*(exchange(p, (2 << 20) + i) for i, p in enumerate(users)))
        await aio.sleep(.025)
        assert not traffic.done()
        await left.kill()
        await traffic
        assert accepted == 2
        await right.kill()
        paused = aio.gather(*(exchange(p, 131073) for p in users))
        await aio.sleep(.4)
        assert not paused.done()
        await left.start()
        await paused
        await right.start()
        await left.kill()
        for reader, writer in users:
            writer.write(b"after")
            await writer.drain()
            writer.write_eof()
            assert await reader.read() == b"aftertail"
        assert accepted == 2
        print("PASS", lanes, "lanes, independent restart, half-close, backend connections", accepted)


async def lost_owner():
    # An unknown session must never be converted to a new backend dial.
    accepted = 0

    async def count(reader, writer):
        nonlocal accepted
        accepted += 1
        try:
            await reader.read()
        except OSError:
            pass
        finally:
            writer.close()

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await aio.start_server(count, HOST, lab.V4))
        proc = await owner(stack, "anchor", lab.TARGET, "--target", addr(lab.V4))
        ctx = ssl.create_default_context(cafile=ROOT / "root.pem")
        ctx.load_cert_chain(ROOT / "renewed.pem", ROOT / "renewed.key")

        async def connect(token):
            reader, writer = await aio.open_connection(HOST, lab.TARGET, ssl=ctx,
                                                       server_hostname="test.local")
            stack.callback(writer.close)
            writer.write(b"WSC1" + token)
            await writer.drain()
            return reader, writer

        reader, writer = await connect(bytes(32))
        assert await reader.readexactly(4) == b"WSC1"
        ticket = await reader.readexactly(32)
        writer.write(b"+")
        await writer.drain()
        await lab.wait_for(lambda: accepted == 1)
        await stop(proc)
        await owner(stack, "anchor", lab.TARGET, "--target", addr(lab.V4))
        reader, _ = await connect(ticket)
        assert await reader.read(1) == b""
        assert accepted == 1
        print("PASS expired session rejected after owner restart")


async def main():
    if DIRECT:
        lab.HUB = lab.TARGET
    for lanes in (1, 2):
        await aio.wait_for(test(lanes), 60)
    await aio.wait_for(lost_owner(), 15)


if __name__ == "__main__":
    aio.run(main())
