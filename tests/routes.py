"""Loopback coverage for route placement, restart and health deadlines."""
import asyncio as a
import errno
import json
import signal
import lab


async def maintenance(role, process):
    path = lab.ROOT / f"{role}.json"

    def snapshot():
        return json.loads(path.read_text())

    r, w = await a.open_connection(lab.HOST, lab.USER)
    try:
        w.write(b"first")
        assert await r.readexactly(5) == b"first"
        process.send_signal(signal.SIGUSR1)
        await lab.wait_for(lambda: snapshot()["maintenance"])
        assert not snapshot()["drained"]
        try:
            async with a.timeout(3):
                await lab.transfer(64)
        except (ConnectionError, EOFError):
            pass
        except OSError as exc:
            # Linux may observe the rejection before transfer calls write_eof.
            if exc.errno != errno.ENOTCONN:
                raise
        else:
            raise AssertionError("new request admitted during maintenance")
        # Existing users survive beyond the normal termination grace period.
        await a.sleep(5.2)
        w.write(b"last")
        assert await r.readexactly(4) == b"last"
        w.write_eof()
        assert await r.read(1) == b""
    finally:
        w.close()
    await lab.wait_for(lambda: snapshot()["drained"])
    print("drained", role, "with original stream intact", flush=True)


async def routes():
    primary, backup = lab.Route(), lab.Route()
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET), \
               await a.start_server(primary.accept, lab.HOST, lab.FIRST), \
               await a.start_server(backup.accept, lab.HOST, lab.SECOND):
        def start():
            return lab.start("server", sessions=2, control_silence=8, load_aware=True)

        server = start()
        try:
            await lab.wait_for(lambda: (lab.ROOT / "server.json").exists())
            client = lab.start("client", sessions=2, pool=2, spread_routes=True,
                               control_silence=8, hub=f"{lab.HOST}:{lab.FIRST}",
                               backups=[f"{lab.HOST}:{lab.SECOND}"])
            try:
                await lab.wait_for(lambda: len(primary.links) == 2 and len(backup.links) == 1)
                await lab.ready("split warm pool")
                await lab.wait_for(lambda: len(lab.status()["route_load"]) == 2)
                assert all(r["carriers"] == 1 for r in lab.status()["route_load"])
                await a.gather(*(lab.transfer(65536) for _ in range(12)))
                await maintenance("server", server)
                await lab.stop(server)
                server = start()
                await lab.wait_for(lambda: lab.status()["reconnects"] >= 1)
                await lab.ready("new streams after server restart")
                await maintenance("client", client)
                client.send_signal(signal.SIGUSR2)
                await lab.wait_for(lambda: not lab.status()["maintenance"])
                await lab.ready("cancelled maintenance")
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def probe():
    slow = lab.Route()

    async def delayed(reader, writer):
        await a.sleep(1.4)
        await slow.accept(reader, writer)

    async with await a.start_server(delayed, lab.HOST, lab.SECOND):
        server = lab.start("server")
        try:
            await lab.wait_for(lambda: (lab.ROOT / "server.json").exists())
            client = lab.start("client", health=True, dial=1, probe_timeout=4,
                               backups=[f"{lab.HOST}:{lab.SECOND}"])
            try:
                await lab.wait_for(lambda: (lab.ROOT / "client.json").exists() and lab.status()["health"])
                sample = lab.status()["health"][1]["sample"]
                assert sample["reachable"] and sample["rtt_ms"] >= 1300, sample
                print("probe outlived normal dial", sample["rtt_ms"])
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


if __name__ == "__main__":
    a.run(routes())
    a.run(probe())
