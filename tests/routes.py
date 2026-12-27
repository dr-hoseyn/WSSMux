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


async def manual_probe():
    # WSMux has two handshake round trips and a separate payload round trip.
    route = lab.Route()
    async with await a.start_server(route.accept, lab.HOST, lab.V4):
        server = lab.start("server", protocol="wsmux")
        try:
            await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                               and json.loads((lab.ROOT / "server.json").read_text())["state"] == "running")
            cfg = lab.ROOT / "manual-probe.toml"
            cfg.write_text(f'role="client"\nprotocol="wsmux"\ndial=1\nhub="{lab.HOST}:{lab.V4}"\n'
                           f'token_file="{lab.KEY.as_posix()}"\nallow=["{lab.TARGET_ADDR}"]\n')
            for delay in (0, .19):
                route.delay = delay
                proc = await a.create_subprocess_exec(lab.BIN, "probe", "--config", cfg,
                                                      stdout=a.subprocess.PIPE, stderr=a.subprocess.PIPE)
                out, err = await a.wait_for(proc.communicate(), 5)
                if delay:
                    assert proc.returncode and b"probe deadline exceeded" in err, (out, err)
                else:
                    assert not proc.returncode and b"16384 bytes" in out, (out, err)
        finally:
            await lab.stop(server)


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


async def shutdown_drain(server):
    path = lab.ROOT / "server.json"
    r, w = await a.open_connection(lab.HOST, lab.USER)
    try:
        w.write(b"first")
        assert await a.wait_for(r.readexactly(5), 3) == b"first"
        server.terminate()
        await lab.wait_for(lambda: json.loads(path.read_text())["state"] == "stopping")
        snapshot = json.loads(path.read_text())
        assert snapshot["pid"] == server.pid and snapshot["connections"] == 1, snapshot

        # The same connection must still work after the old five-second grace.
        await a.sleep(5.2)
        w.write(b"last")
        assert await a.wait_for(r.readexactly(4), 3) == b"last"
        w.write_eof()
        assert await a.wait_for(r.read(1), 3) == b""
    finally:
        w.close()
        await w.wait_closed()
    assert await a.to_thread(server.wait, 4) == 0


async def routes():
    primary, backup = lab.Route(), lab.Route()
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET), \
               await a.start_server(primary.accept, lab.HOST, lab.FIRST), \
               await a.start_server(backup.accept, lab.HOST, lab.SECOND):
        def start():
            return lab.start("server", sessions=2, control_silence=8, load_aware=True,
                             shutdown_drain_seconds=15)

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
                await shutdown_drain(server)
            finally:
                await lab.stop(client)
        finally:
            if server.poll() is None:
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
    server = tomllib.loads(Path("configs/server.toml").read_text())
    client = tomllib.loads(Path("configs/client.toml").read_text())
    (rule,) = server["map"]
    target = rule.split("=", 1)[1]
    hosts = [f"127.0.0.{i}" for i in range(1, 5)]
    assert client["allow"] == [target]
    assert target == "127.0.0.1:9000"
    target = target.replace("9000", str(lab.TARGET))
    expanded = "|".join(f"{host}:{lab.TARGET}" for host in hosts)
    hits = Counter()

    async def backend(reader, writer):
        hits[writer.get_extra_info("sockname")[0]] += 1
        await lab.echo(reader, writer)

    async with AsyncExitStack() as stack:
        listeners = []
        for host in hosts:
            listener = await a.start_server(backend, host, lab.TARGET)
            listeners.append(await stack.enter_async_context(listener))
        async with AsyncExitStack() as peers:
            for role in ("server", "client"):
                peer = lab.start(role, sessions=1, target=target)
                peers.push_async_callback(lab.stop, peer)
            await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                               and lab.status()["current_carriers"] == 1)
            for _ in range(4):
                await lab.transfer()
            assert hits == Counter({hosts[0]: 4}), hits
        hits.clear()

        # Match the optional shorthand with the equivalent explicit allow list.
        for role, configured_target in (("server", f"loopback4({lab.TARGET})"), ("client", expanded)):
            peer = lab.start(role, sessions=1, target=configured_target)
            stack.push_async_callback(lab.stop, peer)
        await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                           and lab.status()["current_carriers"] == 1)
        for _ in range(16):
            await lab.transfer()
        assert hits == Counter({h: 4 for h in hosts}), hits
        print("loopback backend rotation", hits)

        # A backend bound only on the first address still accepts new streams.
        for listener in listeners[1:]:
            listener.close()
            await listener.wait_closed()
        hits.clear()
        for _ in range(8):
            await lab.transfer()
        assert hits == Counter({hosts[0]: 8}), hits
        print("single listener fallback", hits)


if __name__ == "__main__":
    a.run(manual_probe())
    a.run(a.wait_for(loopback_rotation(), 30))
    a.run(routes())
    a.run(probe())
