"""Loopback coverage for route placement, restart and health deadlines."""
import asyncio as a
from collections import Counter
from contextlib import AsyncExitStack
import errno
from pathlib import Path
import tomllib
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


async def loopback_rotation():
    def example(role, key):
        lines = Path(f"configs/{role}.toml").read_text().splitlines()
        line, = [line[2:] for line in lines if line.startswith(f"# {key} = ")]
        return tomllib.loads(line)[key][0]

    target = example("server", "map").split("=", 1)[1]
    hosts = [f"127.0.0.{i}" for i in range(1, 5)]
    assert target == example("client", "allow") == "|".join(f"{h}:9000" for h in hosts)
    target = target.replace(":9000", f":{lab.TARGET}")
    hits = Counter()

    async def backend(reader, writer):
        hits[writer.get_extra_info("sockname")[0]] += 1
        await lab.echo(reader, writer)

    async with AsyncExitStack() as stack:
        for host in hosts:
            await stack.enter_async_context(await a.start_server(backend, host, lab.TARGET))
        for role in ("server", "client"):
            peer = lab.start(role, sessions=1, target=target)
            stack.push_async_callback(lab.stop, peer)
        await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                           and lab.status()["current_carriers"] == 1)
        for _ in range(16):
            await lab.transfer()
        assert hits == Counter({h: 4 for h in hosts}), hits
        print("loopback backend rotation", hits)


if __name__ == "__main__":
    a.run(a.wait_for(loopback_rotation(), 30))
    a.run(routes())
    a.run(probe())
