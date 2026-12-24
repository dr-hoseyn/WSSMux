"""A paused reader survives, a dead client is replaced, a crowd locks nobody out."""
import asyncio as a
import json
import os
import signal
import socket
import time

import lab

TOTAL = 24 << 20


async def backend(reader, writer):
    try:
        if await reader.readexactly(1) == b"D":
            writer.write(bytes(TOTAL))
            await writer.drain()
            writer.write_eof()
        else:
            writer.write(b"+")
        await reader.read()
    except (ConnectionError, EOFError):
        pass
    finally:
        writer.close()


async def usable(limit):
    began = time.monotonic()
    while time.monotonic() - began < limit:
        try:
            async with a.timeout(1):
                reader, writer = await a.open_connection(lab.HOST, lab.USER)
                try:
                    writer.write(b"E")
                    assert await reader.readexactly(1) == b"+"
                    return time.monotonic() - began
                finally:
                    writer.close()
        except (TimeoutError, OSError, EOFError):
            await a.sleep(.1)
    raise AssertionError("tunnel unusable")


async def listening():
    path = lab.ROOT / "server.json"
    await lab.wait_for(lambda: path.exists() and json.loads(path.read_text())["pid"])


async def paused_reader():
    # Far more room than one user can fill, so nobody else is waiting.
    server = lab.start("server", sessions=1)
    try:
        await listening()
        client = lab.start("client", sessions=1)
        try:
            await usable(15)
            with socket.create_connection((lab.HOST, lab.USER)) as sock:
                sock.sendall(b"D")
                await a.sleep(35)
                sock.settimeout(5)

                def drain():
                    count = 0
                    while data := sock.recv(1 << 20):
                        count += len(data)
                    return count
                assert await a.to_thread(drain) == TOTAL
            print("paused reader resumed after 35 seconds")
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


async def dead_client():
    route = lab.Route()
    async with await a.start_server(route.accept, lab.HOST, lab.V4):
        server = lab.start("server", sessions=2)
        try:
            await listening()
            first = lab.start("client", sessions=2, hub=f"{lab.HOST}:{lab.V4}")
            try:
                await usable(15)
                await a.sleep(4)
                # The host disappears without FIN or RST.
                route.silent = True
                first.send_signal(signal.SIGSTOP)
                (lab.ROOT / "client.json.lock").unlink(missing_ok=True)
                second = lab.start("client", sessions=2)
                try:
                    print("successor took over in", round(await usable(12), 1), "seconds")
                finally:
                    await lab.stop(second)
            finally:
                first.kill()
                first.wait()
        finally:
            await lab.stop(server)


async def crowd():
    server = lab.start("server", sessions=2)
    tasks = []

    async def dialer(source):
        while True:
            try:
                reader, writer = await a.open_connection(
                    lab.HOST, lab.HUB, local_addr=(source, 0))
                try:
                    await reader.read()
                finally:
                    writer.close()
            except OSError:
                pass
            await a.sleep(.05)

    try:
        await listening()
        client = lab.start("client", sessions=2)
        try:
            await usable(15)
        finally:
            await lab.stop(client)
        tasks = [a.create_task(dialer(f"127.0.0.{2 + n % 8}")) for n in range(160)]
        await a.sleep(1)
        client = lab.start("client", sessions=2)
        try:
            await usable(8)
        finally:
            await lab.stop(client)
        print("verified client passed a crowd from eight sources")
    finally:
        for task in tasks:
            task.cancel()
        await a.gather(*tasks, return_exceptions=True)
        await lab.stop(server)


async def main():
    os.environ.pop("WSSMUX_STRIPE", None)
    async with await a.start_server(backend, lab.HOST, lab.TARGET):
        await dead_client()
        await crowd()
        await paused_reader()


a.run(a.wait_for(main(), 150))
