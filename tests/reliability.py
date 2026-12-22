"""Regression tests for live control replacement, FD pressure and relay limits."""
import asyncio as a
import json
import os
import resource
import subprocess

import lab


async def snapshot(role, predicate):
    path = lab.ROOT / (role + ".json")
    async with a.timeout(10):
        while True:
            if path.exists():
                status = json.loads(path.read_text())
                if predicate(status):
                    return status
            await a.sleep(.05)


async def echo_pair(pair, payload):
    reader, writer = pair
    writer.write(payload)
    await writer.drain()
    assert await a.wait_for(reader.readexactly(len(payload)), 4) == payload


async def replacement(route, server):
    pairs = []
    try:
        await lab.ready("initial")
        await lab.wait_for(lambda: len(route.links) == 3)
        striped = os.getenv("WSSMUX_STRIPE") == "1"
        await snapshot("server", lambda s: s["carriers"] == 2 and not s["connections"])
        for _ in range(1 if striped else 8):
            pair = await a.open_connection(lab.HOST, lab.USER)
            pairs.append(pair)
            await echo_pair(pair, b"before")
        if striped:
            await snapshot("server", lambda s: s["streams"] == 2 and s["striped"] > 0)
        old = route.links[1:]
        route.links[0].close()
        await snapshot("client", lambda s: s["reconnects"] > 0)
        await lab.ready("replacement")
        for pair in pairs:
            await echo_pair(pair, os.urandom(131073) if striped else b"after")
        assert all(w in route.links for w in old)
        print("control replacement preserved users", len(pairs), "striped", striped)
    finally:
        for _, writer in pairs:
            writer.close()
    await lab.wait_for(lambda: all(w not in route.links for w in old))
    initial = await snapshot("server", lambda s: not s["connections"])
    before = resource.prlimit(server.pid, resource.RLIMIT_NOFILE)
    used = initial["fd_open"]
    if used is None:
        from pathlib import Path
        used = len(list(Path(f"/proc/{server.pid}/fd").iterdir()))
    try:
        resource.prlimit(server.pid, resource.RLIMIT_NOFILE, (used + 5, before[1]))
        await snapshot("server", lambda s: s["fd_paused"])
        queued = a.create_task(lab.transfer())
        await a.sleep(.35)
        assert not queued.done()
        assert (await snapshot("server", lambda s: s["fd_paused"]))["connections"] == 0
    finally:
        resource.prlimit(server.pid, resource.RLIMIT_NOFILE, before)
    await a.wait_for(queued, 4)
    restored = await snapshot("server", lambda s: not s["fd_paused"])
    assert restored["fd_accept_errors"] == initial["fd_accept_errors"]
    print("pre-accept pressure gate recovered without EMFILE")


async def stalled(reader, writer):
    try:
        await reader.read()
        await a.sleep(4)
    finally:
        writer.close()


async def relay_limits():
    cfg = lab.ROOT / "client.toml"
    cfg.write_text(cfg.read_text() + "half = 1\nreceive_total = 8388608\n")
    client = subprocess.Popen([lab.BIN, "client", "--config", cfg])
    try:
        state = await snapshot("client", lambda s: s["pid"] == client.pid and s["carriers"])
        assert state["carrier_limit"] == 6
        assert state["receive_total"] == 8388608 and not state["receive_total_auto"]
        assert state["receive_per_carrier"] == state["stream_window"] == 8388608 // 6
        async with await a.start_server(stalled, lab.HOST, lab.TARGET):
            reader, writer = await a.open_connection(lab.HOST, lab.USER)
            try:
                writer.write(b"half")
                writer.write_eof()
                try:
                    assert await a.wait_for(reader.read(1), 3) == b""
                except ConnectionError:
                    pass
                await snapshot("client", lambda s: s["half_expired"] and not s["half_closed"])
            finally:
                writer.close()
        try:
            await a.wait_for(lab.transfer(), 4)
        except (ConnectionError, EOFError):
            pass
        else:
            raise AssertionError("unavailable backend succeeded")
        await snapshot("client", lambda s: s["backend_failures"] and s["backend_refused"])
        print("receive credit, half-close expiry and backend counters verified")
    finally:
        await lab.stop(client)


async def main():
    route = lab.Route()
    async with await a.start_server(route.accept, lab.HOST, lab.V4):
        server = lab.start("server", sessions=2, pool=2, version="2")
        try:
            async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
                client = lab.start("client", hub=f"{lab.HOST}:{lab.V4}", sessions=2, pool=2, version="2")
                try:
                    await replacement(route, server)
                finally:
                    await lab.stop(client)
            await relay_limits()
        finally:
            await lab.stop(server)


a.run(a.wait_for(main(), 75))
