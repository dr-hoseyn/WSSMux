"""Exercise both admission limits and transient EMFILE on isolated Linux children."""
import asyncio as a
import errno
import json
import os
import resource
import subprocess
from pathlib import Path

import lab

NOFILE = resource.RLIMIT_NOFILE
CARRIERS = int(os.getenv("FD_TEST_CARRIERS", "2"))
SOFT = int(os.getenv("FD_TEST_SOFT", "128"))


def start(role, limited):
    previous = resource.getrlimit(NOFILE)
    try:
        if role == limited:
            resource.setrlimit(NOFILE, (SOFT, previous[1]))
        return lab.start(role, sessions=CARRIERS, pool=CARRIERS)
    finally:
        resource.setrlimit(NOFILE, previous)


async def snapshot(role, ready):
    path = lab.ROOT / (role + ".json")
    async with a.timeout(12):
        while True:
            if path.exists():
                status = json.loads(path.read_text())
                if ready(status):
                    return status
            await a.sleep(.05)


async def exercise(limited, server):
    await lab.ready(limited)
    status = await snapshot(limited, lambda s: s["carriers"] == CARRIERS and not s["connections"])
    cap = status["effective_limit"]
    assert status["fd_soft_limit"] == SOFT and 0 < cap < SOFT < status["configured_limit"]
    held = []
    try:
        for _ in range(cap):
            r, w = await a.open_connection(lab.HOST, lab.USER)
            held.append((r, w))
            w.write(b"a")
            assert await r.readexactly(1) == b"a"
        for _ in range(8):
            try:
                async with a.timeout(3):
                    r, w = await a.open_connection(lab.HOST, lab.USER)
                    try:
                        w.write(b"x")
                        assert await r.read(1) == b"", "excess transfer was admitted"
                    finally:
                        w.close()
            except ConnectionError:
                pass
        # Fixed peers now negotiate the smaller ceiling. Excess users are
        # rejected at ingress even when the client has the lower FD limit.
        ingress = await snapshot("server", lambda s: s["rejected_users"] >= 8)
        assert ingress["agreed_limit"] == cap
        full = await snapshot(limited, lambda s: s["connections"] == cap)
        assert full["connections"] == cap and full["fd_accept_errors"] == 0
        assert full["fd_open"] is None or full["fd_open"] < SOFT
        print("saturated", limited, full["carriers"], cap, full["fd_open"], ingress["rejected_users"])
        await a.to_thread(subprocess.run, ["prlimit", "--nofile=20:20", "--", lab.BIN, "probe", "--config",
                          lab.ROOT / "client.toml"], check=True, timeout=10)
        for r, w in held:
            w.write(b"b")
            assert await r.readexactly(1) == b"b"
    finally:
        for _, w in held:
            w.close()
    await snapshot(limited, lambda s: not s["connections"])
    await lab.ready("released " + limited)
    if limited == "server":
        # Force the kernel error separately from ordinary overload. Never
        # lower the hard limit or touch any process outside this test.
        live_r, live_w = await a.open_connection(lab.HOST, lab.USER)
        try:
            live_w.write(b"before")
            assert await a.wait_for(live_r.readexactly(6), 2) == b"before"
            before = await snapshot("server", lambda s: s["connections"] == 1)
            fd_dir = Path(f"/proc/{server.pid}/fd")
            initial_fds = len(list(fd_dir.iterdir()))
            limits = resource.prlimit(server.pid, NOFILE)
            began = a.get_running_loop().time()
            try:
                resource.prlimit(server.pid, NOFILE, (3, limits[1]))
                queued = a.create_task(lab.transfer(64))
                probe = await a.create_subprocess_exec(
                    lab.BIN, "probe", "--config", lab.ROOT / "client.toml"
                )
                await a.sleep(.4)
                live_w.write(b"during")
                assert await a.wait_for(live_r.readexactly(6), 2) == b"during"
                assert not queued.done()
            finally:
                resource.prlimit(server.pid, NOFILE, limits)
            await a.wait_for(queued, 5)
            assert await a.wait_for(probe.wait(), 10) == 0
            recovered = await snapshot("server", lambda s: not s["fd_paused"]
                                       and s["fd_accept_errors"] > before["fd_accept_errors"])
            assert recovered["pid"] == server.pid
            elapsed = a.get_running_loop().time() - began
            # One mapped listener and one hub, each backing off 50 ms per error.
            errors = recovered["fd_accept_errors"] - before["fd_accept_errors"]
            assert errors <= 2 * (1 + elapsed / .05)
            async with a.timeout(5):
                while len(list(fd_dir.iterdir())) > initial_fds:
                    await a.sleep(.05)
            print("EMFILE recovered in same process", recovered["fd_accept_errors"])
        finally:
            live_w.close()


async def client_pressure(client):
    r, w = await a.open_connection(lab.HOST, lab.USER)
    limits = resource.prlimit(client.pid, NOFILE)
    try:
        w.write(b"a")
        assert await r.readexactly(1) == b"a"
        before = await snapshot("client", lambda s: s["connections"] == 1)
        used = len(list(Path(f"/proc/{client.pid}/fd").iterdir()))
        resource.prlimit(client.pid, NOFILE, (used + 5, limits[1]))
        await snapshot("client", lambda s: s["fd_paused"] and not s["resource_remaining"])
        try:
            await a.wait_for(lab.transfer(64), 3)
        except (ConnectionError, a.IncompleteReadError):
            pass
        except OSError as exc:
            # The reset can arrive before asyncio writes the FIN.
            if exc.errno != errno.ENOTCONN:
                raise
        else:
            raise AssertionError("admitted under client FD pressure")
        await snapshot("client", lambda s: s["fd_rejected"] > before["fd_rejected"])
        w.write(b"b")
        assert await r.readexactly(1) == b"b"
    finally:
        resource.prlimit(client.pid, NOFILE, limits)
        w.close()
    await snapshot("client", lambda s: not s["fd_paused"] and s["resource_remaining"])
    await lab.transfer(64)


async def main():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        for role in ("server", "client"):
            server = start("server", role)
            try:
                client = start("client", role)
                try:
                    await a.wait_for(exercise(role, server), 60)
                    if role == "client":
                        await a.wait_for(client_pressure(client), 45)
                finally:
                    await lab.stop(client)
            finally:
                await lab.stop(server)


if __name__ == "__main__":
    a.run(main())
