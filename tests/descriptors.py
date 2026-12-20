"""Exercise both admission limits and transient EMFILE on isolated Linux children."""
import asyncio as a
import json
import resource
import subprocess

import lab

NOFILE = resource.RLIMIT_NOFILE


def start(role, limited):
    previous = resource.getrlimit(NOFILE)
    try:
        if role == limited:
            resource.setrlimit(NOFILE, (128, previous[1]))
        return lab.start(role, sessions=2)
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
    status = await snapshot(limited, lambda s: s["carriers"] and not s["connections"])
    cap = status["effective_limit"]
    assert status["fd_soft_limit"] == 128 and 0 < cap < 128 < status["configured_limit"]
    held = []
    try:
        for _ in range(cap):
            r, w = await a.open_connection(lab.HOST, lab.USER)
            held.append((r, w))
            w.write(b"a")
            assert await r.readexactly(1) == b"a"
        for _ in range(8):
            try:
                await a.wait_for(lab.transfer(), 3)
            except (ConnectionError, EOFError):
                continue
            raise AssertionError("excess transfer was admitted")
        full = await snapshot(limited, lambda s: s["rejected_users"] >= 8)
        assert full["connections"] == cap and full["fd_accept_errors"] == 0
        assert full["fd_open"] is None or full["fd_open"] < 128
        print("saturated", limited, cap, full["fd_open"], full["rejected_users"])
        await a.to_thread(subprocess.run, [lab.BIN, "probe", "--config",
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
        limits = resource.prlimit(server.pid, NOFILE)
        try:
            resource.prlimit(server.pid, NOFILE, (3, limits[1]))
            r, w = await a.open_connection(lab.HOST, lab.USER)
            w.write(b"ok")
            await a.sleep(.4)
        finally:
            resource.prlimit(server.pid, NOFILE, limits)
        try:
            assert await a.wait_for(r.readexactly(2), 5) == b"ok"
        finally:
            w.close()
        recovered = await snapshot("server", lambda s: s["fd_accept_errors"] > 0)
        assert recovered["pid"] == server.pid
        print("EMFILE recovered in same process", recovered["fd_accept_errors"])


async def main():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        for role in ("server", "client"):
            server = start("server", role)
            try:
                client = start("client", role)
                try:
                    await a.wait_for(exercise(role, server), 60)
                finally:
                    await lab.stop(client)
            finally:
                await lab.stop(server)


if __name__ == "__main__":
    a.run(main())
