"""Exercise logical carrier replacement through real WSSMux and WSMux loopback relays."""
import asyncio as a
from contextlib import AsyncExitStack
import json
import os
import sys

import lab


async def exercise(version, protocol="wssmux"):
    primary, backup = lab.Route(), lab.Route()
    primary.delay = backup.delay = .004
    accepted = 0
    final = a.Event()
    half_closed = a.Event()

    async def backend(reader, writer):
        nonlocal accepted
        accepted += 1
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
            half_closed.set()
            await final.wait()
            writer.write(b"trailer")
            await writer.drain()
        finally:
            writer.close()

    async with await a.start_server(backend, lab.HOST, lab.TARGET), \
               await a.start_server(primary.accept, lab.HOST, lab.FIRST), \
               await a.start_server(backup.accept, lab.HOST, lab.SECOND):
        server = lab.start("server", protocol=protocol, version=version, sessions=1, per=8, load_aware=True)
        try:
            await lab.wait_for(lambda: (lab.ROOT / "server.json").exists())
            client = lab.start("client", protocol=protocol, version=version, sessions=1, per=8,
                               hub=f"{lab.HOST}:{lab.FIRST}", backups=[f"{lab.HOST}:{lab.SECOND}"])
            users = []
            try:
                await lab.wait_for(lambda: len(primary.links) == 2)
                for _ in range(3):
                    users.append(await a.open_connection(lab.HOST, lab.USER))

                async def exchange(pair, data):
                    r, w = pair
                    w.write(data)
                    await w.drain()
                    assert await r.readexactly(len(data)) == data

                await a.gather(*(exchange(u, b"ready") for u in users))
                control = primary.links[0]
                for old, new in [(primary, backup), (backup, primary)]:
                    packets = [os.urandom((2 << 20) + i) for i in range(len(users))]
                    running = a.gather(*(exchange(u, data) for u, data in zip(users, packets)))
                    await a.sleep(.025)
                    assert not running.done()
                    old.open = False
                    old.links[-1].transport.abort()
                    await lab.wait_for(lambda: any(link != control for link in new.links))
                    await a.wait_for(running, 20)
                    old.open = True
                    assert accepted == len(users)
                    if sys.platform == "linux" and version == "2":
                        # Only one data carrier exists. After the old socket
                        # closes, both directions must sample the new tuple.
                        def samples():
                            return tuple(json.loads((lab.ROOT / (role + ".json")).read_text())
                                         ["tcp_samples"] for role in ("server", "client"))

                        await a.sleep(1.5)
                        before = samples()
                        if min(before) > 0:
                            await exchange(users[0], os.urandom(131072))
                            await lab.wait_for(lambda: all(x > y for x, y in zip(samples(), before)))
                            print("TCP feedback resumed", before, samples(), flush=True)
                # Both data and control disappear after a TCP half-close.
                for _, w in users:
                    w.write_eof()
                await half_closed.wait()
                primary.cut()
                await lab.wait_for(lambda: len(backup.links) >= 2)
                final.set()
                for r, _ in users:
                    assert await a.wait_for(r.read(), 12) == b"trailer"
                assert accepted == len(users)
                await lab.wait_for(lambda: lab.status()["carrier_resumes"] >= 3)
                print("resume", protocol, version, "unchanged backend connections", accepted, flush=True)
            finally:
                final.set()
                for _, w in users:
                    w.close()
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def silence():
    # No FIN or RST. Both the original control and data sockets go silent.
    primary, backup = lab.Route(), lab.Route()
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET), \
               await a.start_server(primary.accept, lab.HOST, lab.FIRST), \
               await a.start_server(backup.accept, lab.HOST, lab.SECOND):
        server = lab.start("server", sessions=1)
        try:
            await lab.wait_for(lambda: (lab.ROOT / "server.json").exists())
            client = lab.start("client", hub=f"{lab.HOST}:{lab.FIRST}", sessions=1,
                               backups=[f"{lab.HOST}:{lab.SECOND}"])
            try:
                await lab.wait_for(lambda: len(primary.links) == 2)
                reader, writer = await a.open_connection(lab.HOST, lab.USER)
                try:
                    writer.write(b"ready")
                    await writer.drain()
                    assert await reader.readexactly(5) == b"ready"
                    # Idle peers must answer probes without an unnecessary redial.
                    await a.sleep(6)
                    assert not backup.links and lab.status()["carrier_resumes"] == 0
                    primary.silent = True
                    data = os.urandom(131073)
                    writer.write(data)
                    await writer.drain()
                    assert await a.wait_for(reader.readexactly(len(data)), 10) == data
                    writer.write_eof()
                    assert await a.wait_for(reader.read(), 5) == b""
                    print("silent path recovered", flush=True)
                finally:
                    writer.close()
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def alternate_rejects_while_owner_is_unreachable():
    primary = lab.Route()
    accepted = 0

    async def backend(reader, writer):
        nonlocal accepted
        accepted += 1
        await lab.echo(reader, writer)

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(backend, lab.HOST, lab.TARGET))
        await stack.enter_async_context(await a.start_server(primary.accept, lab.HOST, lab.FIRST))
        owner = lab.start("server", protocol="wsmux", sessions=1)
        stack.push_async_callback(lab.stop, owner)
        alternate_addr = f"{lab.HOST}:{lab.SECOND}"
        alternate = lab.start("server", protocol="wsmux", sessions=1, hub=alternate_addr,
                              instance="alternate", listen=f"{lab.HOST}:{lab.DEAD}")
        stack.push_async_callback(lab.stop, alternate)
        await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                           and (lab.ROOT / "alternate.json").exists())
        primary_addr = f"{lab.HOST}:{lab.FIRST}"
        client = lab.start("client", protocol="wsmux", sessions=1, hub=primary_addr,
                           backups=[alternate_addr])
        stack.push_async_callback(lab.stop, client)
        await lab.wait_for(lambda: len(primary.links) == 2)
        reader, writer = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(writer.close)
        writer.write(b"before")
        await writer.drain()
        assert await reader.readexactly(6) == b"before"

        # Leave the control channel healthy and make the owning data route
        # unavailable for one complete replacement dial round.
        primary.open = False
        primary.links[-1].transport.abort()

        def attempted_both_routes():
            routes = lab.status()["attempts"]
            return all(routes.get(route, {}).get("failed", 0) > 0
                       for route in (primary_addr, alternate_addr))

        await a.wait_for(lab.wait_for(attempted_both_routes), 8)
        assert lab.status()["recovering_carriers"] == 1
        assert lab.status()["resume_failures"] == 0
        primary.open = True
        writer.write(b"after")
        await writer.drain()
        assert await a.wait_for(reader.readexactly(5), 10) == b"after"
        assert accepted == 1
        await lab.wait_for(lambda: lab.status()["carrier_resumes"] == 1)
        print("resume survived a rejection from a backup without its ticket", flush=True)


async def long_dial_leaves_time_for_carrier_fallback():
    primary = lab.Route()
    attempted_backup = a.Event()

    async def accept_without_forwarding(reader, writer):
        attempted_backup.set()
        try:
            await reader.read()
        finally:
            writer.close()

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(lab.echo, lab.HOST, lab.TARGET))
        await stack.enter_async_context(await a.start_server(primary.accept, lab.HOST, lab.FIRST))
        await stack.enter_async_context(await a.start_server(accept_without_forwarding, lab.HOST, lab.SECOND))
        server = lab.start("server", sessions=1)
        stack.push_async_callback(lab.stop, server)
        client = lab.start("client", sessions=1, dial=120, hub=f"{lab.HOST}:{lab.FIRST}",
                           backups=[f"{lab.HOST}:{lab.SECOND}"])
        stack.push_async_callback(lab.stop, client)
        await lab.ready("long dial fallback")
        reader, writer = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(writer.close)
        writer.write(b"before")
        await writer.drain()
        assert await reader.readexactly(6) == b"before"
        control, data = primary.links
        data.transport.abort()
        await a.wait_for(attempted_backup.wait(), 5)
        writer.write(b"after")
        await writer.drain()
        assert await a.wait_for(reader.readexactly(5), 24) == b"after"
        await lab.wait_for(lambda: lab.status()["carrier_resumes"] == 1)
        assert control in primary.links and lab.status()["reconnects"] == 0
        print("carrier recovered within the shared deadline with dial=120", flush=True)


async def mixed(old):
    # Exercise both application roles with the released binary. Legacy
    # peers use the original WebSocket payload immediately after admission.
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        for server_bin, client_bin in [(old,lab.BIN), (lab.BIN,old)]:
            server = lab.start("server", binary=server_bin, version="2")
            try:
                await lab.wait_for(lambda: (lab.ROOT / "server.json").exists())
                client = lab.start("client", binary=client_bin, version="2")
                try:
                    await lab.ready("mixed")
                    await a.wait_for(lab.transfer(524289), 10)
                    print("mixed carrier", server_bin, client_bin, flush=True)
                finally:
                    await lab.stop(client)
            finally:
                await lab.stop(server)


async def slow_progress():
    # A full binary record takes over seven seconds. TLS reads keep progressing.
    route = lab.Route()
    route.upload_rate = 9000
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET), \
               await a.start_server(route.accept, lab.HOST, lab.V4):
        server = lab.start("server", sessions=1)
        try:
            await lab.wait_for(lambda: (lab.ROOT / "server.json").exists())
            client = lab.start("client", sessions=1, health=False, hub=f"{lab.HOST}:{lab.V4}")
            try:
                await lab.wait_for(lambda: len(route.links) == 2 and lab.status()["current_carriers"] == 1)
                original = route.links.copy()
                await a.wait_for(lab.transfer(196608), 40)
                assert route.links == original
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def main():
    await a.wait_for(alternate_rejects_while_owner_is_unreachable(), 30)
    await a.wait_for(long_dial_leaves_time_for_carrier_fallback(), 35)
    await slow_progress()
    for old in sys.argv[1:]:
        await mixed(old)
    for version in ("1", "2"):
        await a.wait_for(exercise(version), 75)
        await a.wait_for(exercise(version, "wsmux"), 75)
    await a.wait_for(silence(), 55)


if __name__ == "__main__":
    a.run(main())
