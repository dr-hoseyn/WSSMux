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
    user_count = 3
    closed = 0
    half_closed = a.Event()

    async def backend(reader, writer):
        nonlocal accepted, closed
        accepted += 1
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
            closed += 1
            if closed == user_count:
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
                for _ in range(user_count):
                    users.append(await a.open_connection(lab.HOST, lab.USER))

                async def exchange(pair, data):
                    r, w = pair
                    w.write(data)
                    await w.drain()
                    await lab.expect_echo(r, data)

                await a.gather(*(exchange(u, b"ready") for u in users))
                control = primary.links[0]
                for old, new in [(primary, backup), (backup, primary)]:
                    packets = [os.urandom((2 << 20) + i) for i in range(len(users))]
                    running = a.gather(*(exchange(u, data) for u, data in zip(users, packets)))
                    await a.sleep(.025)
                    if running.done():
                        await running
                        raise AssertionError("transfer finished before route failure")
                    old.open = False
                    old.links[-1].transport.abort()
                    await lab.wait_for(lambda: any(link != control for link in new.links))
                    await a.wait_for(running, 20)
                    old.open = True
                    if accepted != len(users):
                        raise AssertionError("backend connection count changed during resume")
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
                    if await a.wait_for(r.read(), 12) != b"trailer":
                        raise AssertionError("incorrect trailer after half-close")
                if accepted != len(users):
                    raise AssertionError("backend connection count changed during resume")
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
                    await lab.expect_echo(reader, b"ready")
                    # Idle peers must answer probes without an unnecessary redial.
                    await a.sleep(6)
                    if backup.links or lab.status()["carrier_resumes"] != 0:
                        raise AssertionError("idle carrier was replaced")
                    primary.silent = True
                    data = os.urandom(131073)
                    writer.write(data)
                    await writer.drain()
                    await a.wait_for(lab.expect_echo(reader, data), 10)
                    writer.write_eof()
                    if await a.wait_for(reader.read(), 5):
                        raise AssertionError("extra data after silent route recovery")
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
        await lab.expect_echo(reader, b"before")

        # Leave the control channel healthy and make the owning data route
        # unavailable for one complete replacement dial round.
        primary.open = False
        primary.links[-1].transport.abort()

        def attempted_both_routes():
            routes = lab.status()["attempts"]
            return all(routes.get(route, {}).get("failed", 0) > 0
                       for route in (primary_addr, alternate_addr))

        await a.wait_for(lab.wait_for(attempted_both_routes), 8)
        if lab.status()["recovering_carriers"] != 1:
            raise AssertionError("expected one recovering carrier")
        if lab.status()["resume_failures"] != 0:
            raise AssertionError("backup rejection ended recovery")
        primary.open = True
        writer.write(b"after")
        await writer.drain()
        await a.wait_for(lab.expect_echo(reader, b"after"), 10)
        if accepted != 1:
            raise AssertionError("backend connection was replaced")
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
        await lab.expect_echo(reader, b"before")
        control, data = primary.links
        data.transport.abort()
        await a.wait_for(attempted_backup.wait(), 5)
        writer.write(b"after")
        await writer.drain()
        await a.wait_for(lab.expect_echo(reader, b"after"), 24)
        await lab.wait_for(lambda: lab.status()["carrier_resumes"] == 1)
        if control not in primary.links or lab.status()["reconnects"] != 0:
            raise AssertionError("carrier replacement disturbed the control channel")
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
                if route.links != original:
                    raise AssertionError("slow but active route was replaced")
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
