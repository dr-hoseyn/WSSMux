"""Linux burst after a live NOFILE reduction. Uses only lab child processes."""
import asyncio as a
import os
from pathlib import Path
import resource

import lab
from descriptors import snapshot


async def burst(server):
    await lab.ready("initial")
    reader, writer = await a.open_connection(lab.HOST, lab.USER)
    writer.write(b"a")
    assert await reader.readexactly(1) == b"a"
    limits = resource.prlimit(server.pid, resource.RLIMIT_NOFILE)
    held = []
    try:
        used = len(list(Path(f"/proc/{server.pid}/fd").iterdir()))
        resource.prlimit(server.pid, resource.RLIMIT_NOFILE, (used + 24, limits[1]))
        await a.sleep(1.5)

        async def send():
            try:
                r, w = await a.open_connection(lab.HOST, lab.USER)
                held.append(w)
                w.write(b"x")
                return await a.wait_for(r.read(1), 1) == b"x"
            except (ConnectionError, TimeoutError):
                return False

        accepted = sum(await a.gather(*(send() for _ in range(64))))
        now = len(list(Path(f"/proc/{server.pid}/fd").iterdir()))
        writer.write(b"b")
        assert await a.wait_for(reader.readexactly(1), 2) == b"b"
    finally:
        resource.prlimit(server.pid, resource.RLIMIT_NOFILE, limits)
        for w in held + [writer]:
            w.close()
    status = await snapshot("server", lambda s: s["fd_current_limit"] == limits[0]
                            and not s["fd_paused"] and not s["connections"])
    print("accepted", accepted, "spare", used + 24 - now, "accept errors",
          status["fd_accept_errors"], "FD rejections", status.get("fd_rejected"))
    if not os.getenv("WSSMUX_TEST_BASELINE"):
        assert 0 < accepted < 24 and used + 24 - now >= 16
        assert not status["fd_accept_errors"] and status["fd_rejected"]
    await lab.ready("restored")


async def main():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        server = lab.start("server", sessions=4, pool=4)
        try:
            client = lab.start("client", sessions=4, pool=4)
            try:
                await a.wait_for(burst(server), 60)
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


if __name__ == "__main__":
    a.run(main())
