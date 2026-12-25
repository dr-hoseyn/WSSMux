"""Reset active uploads and paced backend setups on real TLS carriers."""
import asyncio as a
from contextlib import AsyncExitStack
import os
import socket
import struct

import lab
from generations import status


async def start(stack, limit, rate=0):
    opts = dict(sessions=1, limit=limit, per=limit, version="2")
    server = lab.start("server", **opts)
    stack.push_async_callback(lab.stop, server)
    await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                       and status("server")["state"] == "running")
    client = lab.start("client", backend_rate=rate, dial=15, **opts)
    stack.push_async_callback(lab.stop, client)
    await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                       and status("client")["current_carriers"] == 1
                       and status("server")["current_carriers"] == 1)


def user(stack):
    sock = stack.enter_context(socket.create_connection((lab.HOST, lab.USER), 5))
    linger = struct.pack("HH" if os.name == "nt" else "ii", 1, 0)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
    return sock


async def released():
    await a.wait_for(lab.wait_for(lambda: all(
        status(role)["streams"] == status(role)["connections"] == 0
        for role in ("server", "client"))), 4)


async def blocked_upload():
    async with AsyncExitStack() as stack:
        listener = stack.enter_context(socket.socket())
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        listener.bind((lab.HOST, lab.TARGET))
        listener.listen()
        listener.settimeout(5)
        await start(stack, 1)
        sock = user(stack)
        sock.sendall(b"x")
        # Keep the first backend open without reading until the next user succeeds.
        stack.enter_context((await a.to_thread(listener.accept))[0])
        size = 8 << 20
        await a.to_thread(sock.sendall, bytes(size))
        await lab.wait_for(lambda: status("server")["sent"] >= size + 1
                           and status("client")["buffered_bytes"] > 1 << 20)
        sock.close()
        await released()
        listener.setblocking(False)
        async with await a.start_server(lab.echo, sock=listener):
            await lab.transfer(64)
        print("PASS reset during a blocked TCP write released the only user slot")


async def paced_setup():
    starts = []

    async def backend(reader, writer):
        starts.append(lab.NOW())
        await lab.echo(reader, writer)

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(backend, lab.HOST, lab.TARGET))
        await start(stack, 8, rate=1)
        users = [user(stack) for _ in range(8)]
        for sock in users:
            sock.sendall(b"x")
        await lab.wait_for(lambda: starts and status("client")["connections"] == 8)
        assert len(starts) < 4
        for sock in users:
            sock.close()
        await released()
        before = len(starts)
        # A cancelled reservation must not delay the next dial by the whole queue.
        await a.wait_for(lab.transfer(64), 2)
        await a.sleep(1.2)
        assert len(starts) == before + 1, starts
        assert status("client")["backend_failures"] == 0
        print("PASS cancelled setups released permits and skipped pending dials")


if __name__ == "__main__":
    a.run(a.wait_for(blocked_upload(), 30))
    a.run(a.wait_for(paced_setup(), 30))
