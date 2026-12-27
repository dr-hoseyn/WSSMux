"""Exercise fixed capacity and overlapping striped control generations."""
import asyncio as a
import errno
import json
import os
import subprocess
import tempfile
from contextlib import AsyncExitStack

import lab
from generations import Route, echo, status


async def admission_ready(role, expected):
    proc = await a.create_subprocess_exec(
        lab.BIN, "ready", "--config", lab.ROOT / (role + ".toml"),
        stdout=a.subprocess.DEVNULL)
    assert (await a.wait_for(proc.wait(), 6) == 0) == expected


async def expect_rejection():
    try:
        await lab.transfer(64)
    except (ConnectionError, EOFError):
        return
    except OSError as exc:
        # Linux can observe the reset in shutdown(SHUT_WR) before the read.
        if exc.errno != errno.ENOTCONN:
            raise
        return
    raise AssertionError("excess stream succeeded")


async def refusal_reasons():
    # Keep one waiter on the first mapping while filling the global queue.
    initial = lab.start("server", sessions=1, queue_per_map=1, shutdown_drain_seconds=0,
                        extra_maps=[f"{lab.HOST}:{lab.FIRST}={lab.TARGET_ADDR}"])
    await lab.stop(initial)
    cfg = lab.ROOT / "server.toml"
    cfg.write_text(cfg.read_text() + "queue_limit = 2\nroute_timeout = 30\n")
    with tempfile.TemporaryFile() as log:
        async with AsyncExitStack() as stack:
            server = subprocess.Popen([lab.BIN, "server", "--config", cfg],
                                      stdout=log, stderr=log)
            stack.push_async_callback(lab.stop, server)
            await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                               and status("server")["pid"] == server.pid
                               and status("server")["state"] == "running")
            for count, port in enumerate((lab.USER, lab.FIRST), 1):
                _, writer = await a.open_connection(lab.HOST, port)
                stack.callback(writer.close)
                await lab.wait_for(lambda: status("server")["server_admission"]["queued"] == count)
                await a.wait_for(expect_rejection(), 3)
                await lab.wait_for(lambda: status("server")["queue_full"] == count)
        log.seek(0)
        events = [json.loads(line) for line in log if line.startswith(b"{")]
        reasons = [event["reason"] for event in events if event["event"] == "connection_error"
                   and event["stage"] == "forward"]
        assert reasons == ["mapping_queue_full", "control_queue_full"], reasons
        print("PASS queue refusals keep distinct forwarding reasons")


async def run():
    route = lab.Route()
    async with await a.start_server(route.accept, lab.HOST, lab.V4), \
               await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        server = lab.start("server", sessions=1)
        try:
            client = lab.start("client", hub=f"{lab.HOST}:{lab.V4}", sessions=2, pool=2, limit=2, per=2)
            try:
                await lab.ready("one carrier")
                await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                                   and status("client")["agreed_sessions"] == 1
                                   and status("server")["agreed_limit"] == 2)
                pairs = []
                try:
                    for _ in range(2):
                        pair = await a.open_connection(lab.HOST, lab.USER)
                        pairs.append(pair)
                        assert await echo(pair, b"before")
                    await lab.wait_for(lambda: status("client")["connections"] == 2)
                    await lab.wait_for(lambda: status("server")["connections"] == 2)
                    await admission_ready("client", False)
                    links = tuple(route.links)
                    assert len(links) == 2

                    await a.wait_for(expect_rejection(), 5)
                    retained = await a.gather(*(echo(pair, b"after") for pair in pairs))
                    print("original users retained", sum(retained), flush=True)
                    assert all(retained)
                    assert tuple(route.links) == links
                    _, released = pairs.pop()
                    released.close()
                    await lab.wait_for(lambda: status("client")["connections"] == 1
                                       and status("client")["streams"] == 1
                                       and status("server")["connections"] == 1)

                    async def contend():
                        # An ingress rejection can reach Linux before connect returns.
                        try:
                            pair = await a.open_connection(lab.HOST, lab.USER)
                        except ConnectionResetError:
                            return False
                        pairs.append(pair)
                        return await echo(pair, b"contender")

                    admitted = await a.gather(*(contend() for _ in range(4)))
                    assert sum(admitted) == 1, admitted
                    # One excess connection above and three losing contenders.
                    await lab.wait_for(lambda: status("server")["rejected_users"] == 4)
                    assert await echo(pairs[0], b"retained")
                    print("one free slot admitted one of four concurrent requests", flush=True)
                finally:
                    for _, writer in pairs:
                        writer.close()
                await lab.ready("slots released")
                await lab.wait_for(lambda: all(status(role)["connections"] == 0
                                               for role in ("server", "client")))
                await admission_ready("client", True)
                await admission_ready("server", True)
                assert tuple(route.links) == links
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def abort_after_fin():
    release = a.Event()

    async def backend(reader, writer):
        try:
            data = await reader.read()
            writer.write(data)
            await writer.drain()
            if data == b"hold":
                await release.wait()  # No TCP activity to wake the client relay.
            elif data == b"slow":
                for part in (b"1", b"2", b"3"):
                    await a.sleep(.85)
                    writer.write(part)
                    await writer.drain()
        finally:
            writer.close()

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(backend, lab.HOST, lab.TARGET))
        stack.callback(release.set)
        opts = dict(sessions=1, pool=1, limit=1, per=1, version="2")
        server = lab.start("server", half=2, **opts)
        stack.push_async_callback(lab.stop, server)
        await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                           and status("server")["state"] == "running")
        client = lab.start("client", half=0, **opts)
        stack.push_async_callback(lab.stop, client)
        await lab.wait_for(lambda: status("server")["current_carriers"] == 1)
        # Continued replies extend the idle deadline beyond the original timer.
        reader, writer = await a.open_connection(lab.HOST, lab.USER)
        try:
            writer.write(b"slow")
            writer.write_eof()
            assert await a.wait_for(reader.read(), 6) == b"slow123"
        finally:
            writer.close()
        await lab.wait_for(lambda: status("server")["connections"] == 0)
        assert status("server")["half_expired"] == 0
        reader, writer = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(writer.close)
        writer.write(b"hold")
        writer.write_eof()
        assert await reader.readexactly(4) == b"hold"
        await lab.wait_for(lambda: status("server")["half_expired"] == 1)
        await lab.wait_for(lambda: status("client")["connections"] == 0
                           and status("client")["streams"] == 0)
        assert status("client")["half_expired"] == 0
        await lab.transfer(64)
        print("post-FIN reset released the only slot with an idle backend")


async def recovery_status():
    route = Route()
    gate = a.Event()
    gate.set()
    waiting = a.Event()

    async def accept(reader, writer):
        if not gate.is_set():
            waiting.set()
            await gate.wait()
        await route.accept(reader, writer)

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(accept, lab.HOST, lab.V4))
        await stack.enter_async_context(await a.start_server(lab.echo, lab.HOST, lab.TARGET))
        opts = dict(control_resume=True, sessions=1, pool=1, dial=5)
        server = lab.start("server", **opts)
        stack.push_async_callback(lab.stop, server)
        await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                           and status("server")["state"] == "running")
        client = lab.start("client", hub=f"{lab.HOST}:{lab.V4}", **opts)
        stack.push_async_callback(lab.stop, client)
        roles = ("server", "client")
        await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                           and all(status(role)["current_carriers"] == 1 for role in roles))
        pair = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(pair[1].close)
        assert await echo(pair, b"before")
        gate.clear()
        route.cut_control()
        try:
            await a.wait_for(waiting.wait(), 2)
            # Keep the new handshake pending across a snapshot interval.
            async with a.timeout(2.5):
                await lab.wait_for(lambda: all(status(role)["peer"] is None for role in roles))
            for role in roles:
                assert status(role)["current_carriers"] == 1
                await admission_ready(role, False)
            assert await echo(pair, b"during")
        finally:
            gate.set()
        await lab.wait_for(lambda: all(status(role)["reconnects"] == 1
                                       and status(role)["peer"] for role in roles))
        assert await echo(pair, b"after")
        for role in roles:
            await admission_ready(role, True)
        print("control loss clears readiness while the original data stream remains usable")


async def recover_control():
    primary, backup = Route(), Route()
    backup_addr = f"{lab.HOST}:{lab.SECOND}"
    stall_primary = False

    async def accept_primary(reader, writer):
        if stall_primary:
            await stalled_route(reader, writer)
        else:
            await primary.accept(reader, writer)

    async def stalled_route(reader, writer):
        try:
            await reader.read()
        except ConnectionResetError:
            # A cancelled handshake can end with a reset instead of EOF.
            pass
        finally:
            writer.close()

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(accept_primary, lab.HOST, lab.V4))
        await stack.enter_async_context(await a.start_server(backup.accept, lab.HOST, lab.SECOND))
        await stack.enter_async_context(await a.start_server(lab.echo, lab.HOST, lab.TARGET))
        # A long list of blackholed routes must not consume the rejoin
        # window before a previously verified backup can finish TLS.
        backups = []
        for _ in range(14):
            route = await stack.enter_async_context(
                await a.start_server(stalled_route, lab.HOST, 0)
            )
            backups.append(f"{lab.HOST}:{route.sockets[0].getsockname()[1]}")
        backups.append(backup_addr)
        backup.delay = .08
        opts = dict(control_resume=True, sessions=1, pool=1, version="2")
        server = lab.start("server", **opts)
        stack.push_async_callback(lab.stop, server)
        await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                           and status("server")["state"] == "running")
        client = lab.start("client", hub=f"{lab.HOST}:{lab.V4}", backups=backups,
                           dial=10, health=True, interval=3600, probe_timeout=2, **opts)
        stack.push_async_callback(lab.stop, client)
        await lab.wait_for(lambda: status("server")["current_carriers"] == 1)
        old = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(old[1].close)
        assert await echo(old, b"before")
        await lab.wait_for(lambda: status("client")["health"]
                           and len(primary.links) == 2 and not backup.links)
        assert status("client")["health"][0]["sample"]["reachable"]
        assert status("client")["health"][-1]["sample"]["reachable"]
        control = primary.control
        data, = [w for w in primary.links if w is not control]
        # A silent handshake on the old route must not use the whole rejoin window.
        stall_primary = True
        for i in range(1, 4):
            control.close()
            await lab.wait_for(lambda: all(
                status(role)["reconnects"] >= i for role in ("server", "client")))
            assert await echo(old, b"retained")
            await lab.transfer(32768)
            assert status("client")["peer"] == backup_addr
            if i == 1:
                # The hour-long interval must be interrupted by control replacement.
                await lab.wait_for(lambda: status("client")["health"]
                                   and not status("client")["health"][0]["sample"]["reachable"])
                assert status("client")["health"][-1]["sample"]["probe_transfer_fresh"]
            await lab.wait_for(lambda: primary.links == [data] and len(backup.links) == 1)
            control = backup.control
            assert status("client")["carrier_slots_peak"] == 1
            # A reachable original route must not distract the next rejoin.
            stall_primary = False
        assert status("client")["preferred"] == backup_addr
        print("three control replacements kept the backup route and the original data socket")


async def overlap(limit, idle=False):
    route = Route()
    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(route.accept, lab.HOST, lab.V4))
        await stack.enter_async_context(await a.start_server(lab.echo, lab.HOST, lab.TARGET))
        opts = {"sessions": 2, "pool": 2, "limit": limit, "per": 3, "version": "2"}
        if idle:
            opts.update(drain_seconds=0, drain_idle_seconds=2)
        server = lab.start("server", **opts)
        stack.push_async_callback(lab.stop, server)
        await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                           and status("server")["state"] == "running")
        client = lab.start("client", hub=f"{lab.HOST}:{lab.V4}", **opts)
        stack.push_async_callback(lab.stop, client)
        await lab.wait_for(lambda: status("server")["current_carriers"] == 2)
        old = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(old[1].close)
        assert await echo(old, b"before")
        await lab.wait_for(lambda: status("client")["connections"] == 2)
        route.cut_control()
        if idle:
            # Stay within the first 64 KiB run across two idle intervals.
            for _ in range(24):
                await a.sleep(.2)
                assert await echo(old, b"still active")
            assert status("server")["retiring_carriers"] == 2
            await a.wait_for(lab.wait_for(lambda: all(
                status(role)["connections"] == 0 for role in ("server", "client"))), 8)
            print("paired relay survived activity and expired after silence")
            return
        await lab.wait_for(lambda: all(status(role)["current_carriers"] == 2
                                      and status(role)["retiring_carriers"] == 2
                                      for role in ("server", "client")))
        if limit == 2:
            await admission_ready("server", False)
            await a.wait_for(expect_rejection(), 5)
            await lab.wait_for(lambda: status("server")["rejected_users"] == 1)
            assert await echo(old, b"retained")
            old[1].close()
            await lab.wait_for(lambda: status("server")["live_lanes"] == 0
                               and status("client")["connections"] == 0)
            assert status("client")["rejected_users"] == 0
            await admission_ready("server", True)
            await lab.transfer(64)
            print("full draining pair rejected at ingress and released")
            return
        new = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(new[1].close)
        assert await echo(new, b"new")
        assert await echo(old, b"after")
        await lab.wait_for(lambda: status("client")["connections"] == limit
                           and status("server")["connections"] == 2)
        assert status("client")["rejected_users"] == 0
        assert status("server")["striped"] == limit - 2
        print("overlapping stripe permits", limit)


if __name__ == "__main__":
    a.run(a.wait_for(refusal_reasons(), 20))
    a.run(a.wait_for(run(), 50))
    a.run(a.wait_for(abort_after_fin(), 20))
    a.run(a.wait_for(recovery_status(), 25))
    a.run(a.wait_for(recover_control(), 40))
    os.environ["WSSMUX_STRIPE"] = "1"
    a.run(a.wait_for(overlap(4, idle=True), 35))
    for capacity in (2, 3, 4):
        a.run(a.wait_for(overlap(capacity), 35))
