"""Linux loopback regression checks for abandoned waiters and readiness."""
import asyncio as a
import os
import socket
import struct

import lab
from generations import Route, echo, status


async def check(name, success):
    p = await a.create_subprocess_exec(lab.BIN, name, "--config", lab.ROOT / "client.toml",
                                       stdout=a.subprocess.DEVNULL)
    assert (await a.wait_for(p.wait(), 7) == 0) == success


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


if __name__ == "__main__":
    a.run(a.wait_for(run(), 45))
