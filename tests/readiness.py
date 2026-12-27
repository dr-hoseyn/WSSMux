"""Linux loopback regression checks for abandoned waiters and readiness."""
import asyncio as a
import json
from contextlib import AsyncExitStack
import os
import socket
import struct
import subprocess
import sys

import lab
from generations import Route, echo, status


async def check(name, success, role="client", errors=()):
    p = await a.create_subprocess_exec(lab.BIN, name, "--config", lab.ROOT / (role + ".toml"),
                                       stdout=a.subprocess.DEVNULL, stderr=a.subprocess.PIPE)
    _, stderr = await a.wait_for(p.communicate(), 7)
    assert (p.returncode == 0) == success, stderr
    for error in errors:
        assert error.encode() in stderr, stderr


async def run():
    route = Route()
    async with await a.start_server(route.accept, lab.HOST, lab.V4):
        server = lab.start("server", sessions=1, queue_per_map=1,
                           drain_seconds=0, drain_idle_seconds=2)
        try:
            await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                               and status("server")["state"] == "running")
            with socket.create_connection((lab.HOST, lab.USER), timeout=2) as s:
                s.sendall(b"cancel")
                await lab.wait_for(lambda: status("server")["connections"] == 1)
                s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                             struct.pack("HH" if os.name == "nt" else "ii", 1, 0))
            await a.wait_for(lab.wait_for(lambda: status("server")["queue_abandoned"] == 1
                                          and status("server")["connections"] == 0), 4)
            assert status("server")["control_timeout"] == 0
            print("PASS abandoned queue slot released before timeout")
            async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
                r, w = await a.open_connection(lab.HOST, lab.USER)
                w.write(b"half")
                w.write_eof()
                await a.sleep(.6)
                client = lab.start("client", sessions=1, hub=f"{lab.HOST}:{lab.V4}",
                                   drain_seconds=0, drain_idle_seconds=2)
                try:
                    assert await a.wait_for(r.read(), 6) == b"half"
                    w.close()
                    await lab.wait_for(lambda: status("client")["current_carriers"] == 1)
                    await check("ready", True)
                    if sys.platform == "linux":
                        # Only the probe gets the lower limit. It needs one backend
                        # connection, not the running client's carrier reserves.
                        probe = await a.create_subprocess_exec(
                            "prlimit", "--nofile=20:20", "--", lab.BIN, "ready",
                            "--config", lab.ROOT / "client.toml", stdout=a.subprocess.DEVNULL)
                        assert await a.wait_for(probe.wait(), 7) == 0
                    print("PASS queued half-close and live backend")
                    pair = await a.open_connection(lab.HOST, lab.USER)
                    assert await echo(pair, b"before")
                    route.cut_control()
                    for _ in range(6):
                        await a.sleep(.5)
                        assert await echo(pair, b"active")
                    await a.wait_for(lab.wait_for(lambda: status("server")["connections"] == 0), 7)
                    pair[1].close()
                    assert status("server")["reconnects"] >= 1
                    print("PASS retired carrier active then idle")
                except BaseException:
                    await lab.stop(client)
                    raise
            try:
                await check("tunnel-ready", True)
                await check("ready", False)
                print("PASS unavailable backend detected")
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def capacity_and_pacing():
    async with AsyncExitStack() as stack:
        targets = []
        for port in (lab.TARGET, 0, 0):
            listener = await stack.enter_async_context(await a.start_server(lab.echo, lab.HOST, port))
            targets.append(f"{lab.HOST}:{listener.sockets[0].getsockname()[1]}")
        server = lab.start("server", sessions=1, limit=2, per=2)
        stack.push_async_callback(lab.stop, server)
        client = lab.start("client", sessions=1, limit=2, per=2)
        try:
            await lab.ready("capacity baseline")
        finally:
            await lab.stop(client)
        cfg = lab.ROOT / "client.toml"
        # A permitted but unmapped destination must not gate readiness.
        targets.append(f"{lab.HOST}:{lab.DEAD}")
        cfg.write_text(cfg.read_text().replace(json.dumps([lab.TARGET_ADDR]), json.dumps(targets))
                       + "backend_rate = 1\n")
        client = subprocess.Popen([lab.BIN, "client", "--config", cfg])
        stack.push_async_callback(lab.stop, client)
        await lab.wait_for(lambda: status("client")["pid"] == client.pid
                           and status("client")["current_carriers"] == 1)
        await check("ready", True)
        pairs = []
        for _ in range(2):
            pair = await a.open_connection(lab.HOST, lab.USER)
            stack.callback(pair[1].close)
            pairs.append(pair)
            assert await echo(pair, b"busy")
        await lab.wait_for(lambda: all(status(role)["connections"] == 2 for role in ("client","server")))
        for role in ("client", "server"):
            await check("ready", False, role)
            await check("tunnel-ready", True, role)
        for _, writer in pairs:
            writer.close()
        await lab.wait_for(lambda: all(status(role)["connections"] == 0 for role in ("client","server")))
        for role in ("client", "server"):
            await check("ready", True, role)
        print("PASS unused allow targets ignored, capacity and release")


async def map_readiness():
    missing = f"{lab.HOST}:{lab.DEAD}"
    other = f"{lab.HOST}:{lab.V4}"
    listeners = (f"{lab.HOST}:{lab.FIRST}", f"{lab.HOST}:{lab.SECOND}")
    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(lab.echo, lab.HOST, lab.TARGET))
        server = lab.start(
            "server", sessions=1, limit=8, per=4, users_per_map=1,
            extra_maps=(f"{listeners[0]}={missing}", f"{listeners[1]}={other}"),
        )
        stack.push_async_callback(lab.stop, server)
        client = lab.start("client", sessions=1, limit=8, per=4)
        try:
            await lab.ready("matched map still forwards")
            await lab.wait_for(lambda: all(
                status(role)["current_carriers"] == 1 for role in ("server", "client")
            ))
            await check("ready", False, "server", listeners)
            await check("ready", False, errors=("2 server map target(s)",))
            await check("tunnel-ready", True, "server")
            await check("tunnel-ready", True)
        finally:
            await lab.stop(client)

        cfg = lab.ROOT / "client.toml"
        cfg.write_text(cfg.read_text().replace(
            json.dumps([lab.TARGET_ADDR]), json.dumps([lab.TARGET_ADDR, missing, other]),
        ))
        client = subprocess.Popen([lab.BIN, "client", "--config", cfg])
        stack.push_async_callback(lab.stop, client)
        await lab.wait_for(lambda: status("client")["pid"] == client.pid
                           and status("client")["current_carriers"] == 1)
        await lab.wait_for(lambda: (status("server").get("control_maps") or {}).get("unmatched") == []
                           and status("server")["current_carriers"] == 1)
        await check("ready", True, "server")
        await check("ready", False, errors=(missing, other, "refused"))

        pair = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(pair[1].close)
        assert await echo(pair, b"busy")
        await lab.wait_for(lambda: bool(status("server")["server_admission"]["blocked_maps"]))
        await check("ready", False, "server", (f"{lab.HOST}:{lab.USER}",))
        pair[1].close()
        await lab.wait_for(lambda: not status("server")["server_admission"]["blocked_maps"])
        await check("ready", True, "server")
        print("PASS map mismatch, backend failure details and per-map capacity")


async def paced_burst():
    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(lab.echo, lab.HOST, lab.TARGET))
        server = lab.start("server", sessions=1)
        stack.push_async_callback(lab.stop, server)
        client = lab.start("client", sessions=1, backend_rate=1, dial=10)
        stack.push_async_callback(lab.stop, client)
        await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                           and status("client")["current_carriers"] == 1)
        start = lab.NOW()
        await a.wait_for(a.gather(*(lab.transfer(32) for _ in range(6))), 11)
        assert lab.NOW() - start >= 4.8
        assert status("client")["backend_pacing_timeouts"] == 0
        print("PASS six paced starts within dial budget")


if __name__ == "__main__":
    a.run(a.wait_for(paced_burst(), 35))
    a.run(a.wait_for(run(), 45))
    a.run(a.wait_for(capacity_and_pacing(), 35))
    a.run(a.wait_for(map_readiness(), 45))
