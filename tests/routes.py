"""Loopback coverage for route placement, restart and health deadlines."""
import asyncio as a
from collections import Counter
from contextlib import AsyncExitStack
import errno
from pathlib import Path
import tomllib
import json
import signal
import struct
import lab


async def route_failure_sampling():
    route = lab.Route()
    attempts = 0

    async def accept(reader, writer):
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            # Hold the TLS handshake until the client's dial deadline.
            try:
                await reader.read()
            except ConnectionError:
                pass
            finally:
                writer.close()
        else:
            await route.accept(reader, writer)

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(accept, lab.HOST, lab.V4))
        stack.push_async_callback(lab.stop, lab.start("server"))
        cfg = lab.ROOT / "route-errors.toml"
        cfg.write_text(f'role="client"\ndial=1\nhub="{lab.HOST}:{lab.V4}"\n'
                       f'token_file="{lab.KEY.as_posix()}"\nallow=["{lab.TARGET_ADDR}"]\n'
                       f'ca="{(lab.ROOT / "root.der").as_posix()}"\nname="test.local"\n'
                       f'leaf_sha256="{"00"*32}"\nhealth=false\n')
        client = await a.create_subprocess_exec(lab.BIN, "client", "--config", cfg,
                                                stdout=a.subprocess.PIPE, stderr=a.subprocess.STDOUT)
        failures = []
        retries = 0
        try:
            async with a.timeout(15):
                while retries < 3:
                    line = await client.stdout.readline()
                    assert line, failures
                    event = json.loads(line)
                    if event["event"] == "route_failure":
                        failures.append(event)
                    elif event["event"] == "control_retry":
                        retries += 1
        finally:
            if client.returncode is None:
                client.terminate()
            await client.wait()
        assert [f["count"] for f in failures] == [1, 2, 3], failures
        assert [f["reason_count"] for f in failures] == [1, 2, 1], failures
        assert [f["reason"] for f in failures] == ["timeout", "timeout", "pin_mismatch"], failures


async def remaining_upgrade_budget():
    stall = False
    stalled = a.Event()

    async def unavailable(reader, writer):
        try:
            if stall:
                stalled.set()
                await reader.read()
        except ConnectionError:
            pass
        finally:
            writer.close()

    async def delayed_upgrade(reader, writer):
        upstream, sender = await a.open_connection(lab.HOST, lab.HUB)

        async def pipe(src, dst):
            while data := await src.read(65536):
                dst.write(data)
                await dst.drain()

        # Forward the ClientHello record immediately, even across TCP reads.
        # Delay the rest of the upload beyond the normal two-thirds cut-off.
        async def upload():
            header = await reader.readexactly(5)
            sender.write(header + await reader.readexactly(int.from_bytes(header[3:], "big")))
            await sender.drain()
            await a.sleep(.8)
            await pipe(reader, sender)

        tasks = [a.create_task(upload()), a.create_task(pipe(upstream, writer))]
        try:
            await a.wait(tasks, return_when=a.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await a.gather(*tasks, return_exceptions=True)
            writer.close()
            sender.close()

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(unavailable, lab.HOST, lab.FIRST))
        await stack.enter_async_context(await a.start_server(delayed_upgrade, lab.HOST, lab.SECOND))
        stack.push_async_callback(lab.stop, lab.start("server"))
        await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                           and json.loads((lab.ROOT / "server.json").read_text())["state"] == "running")
        cfg = lab.ROOT / "upgrade-budget.toml"
        slow = f"{lab.HOST}:{lab.SECOND}"
        other = f"{lab.HOST}:{lab.FIRST}"
        # A failed primary and a backup stuck in TLS both leave the
        # remaining upgrade time available to the connected route.
        for stall, primary, backup in [(False, other, slow), (True, slow, other)]:
            cfg.write_text(f'role="client"\ndial=1\nprobe_payload=false\n'
                           f'ca="{(lab.ROOT / "root.der").as_posix()}"\nname="test.local"\n'
                           f'hub="{primary}"\nbackups=["{backup}"]\n'
                           f'token_file="{lab.KEY.as_posix()}"\nallow=["{lab.TARGET_ADDR}"]\n')
            proc = await a.create_subprocess_exec(lab.BIN, "probe", "--config", cfg,
                                                  stdout=a.subprocess.PIPE, stderr=a.subprocess.PIPE)
            out, err = await a.wait_for(proc.communicate(), 5)
            assert not proc.returncode and f"verified {slow}".encode() in out, (out, err)
            if stall:
                assert stalled.is_set()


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


async def target_preludes():
    """Verify cached targets never carry another user's PROXY header or data."""
    async def backend(reader, writer):
        writer.write(b"ready")
        await lab.echo(reader, writer)

    async def exchange(proxy, index):
        reader, writer = await a.open_connection(lab.HOST, lab.USER)
        try:
            payload = bytes([index]) * (513 + index)
            if index % 2:
                writer.write(payload)
                await writer.drain()
            assert await reader.readexactly(5) == b"ready"
            if proxy:
                port = writer.get_extra_info("sockname")[1]
                expected = (b"\r\n\r\n\0\r\nQUIT\n\x21\x11\x00\x0c"
                            + b"\x7f\x00\x00\x01" * 2 + struct.pack("!HH", port, lab.USER))
                assert await reader.readexactly(len(expected)) == expected
            if not index % 2:
                writer.write(payload)
            writer.write_eof()
            assert await reader.readexactly(len(payload)) == payload
            assert await reader.read(1) == b""
        finally:
            writer.close()

    async with await a.start_server(backend, lab.HOST, lab.TARGET):
        for count in (1, 32):
            target = "|".join([lab.TARGET_ADDR] * count)
            for proxy in (False, True):
                async with AsyncExitStack() as stack:
                    for role in ("server", "client"):
                        peer = lab.start(role, sessions=1, target=target, proxy=proxy)
                        stack.push_async_callback(lab.stop, peer)
                    await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                                       and lab.status()["current_carriers"] == 1)
                    await a.gather(*(exchange(proxy, i) for i in range(8)))
                    print("target prelude", len(target), "proxy", proxy)


async def mixed_backend_rotation():
    """Keep repeated ports weighted and allow fallback to a DNS member."""
    hits = Counter()

    async def backend(reader, writer):
        hits[writer.get_extra_info("sockname")[1]] += 1
        await lab.echo(reader, writer)

    async with AsyncExitStack() as stack:
        listeners = []
        for _ in range(3):
            listener = await a.start_server(backend, "127.0.0.1", 0)
            listeners.append(await stack.enter_async_context(listener))
        local, dns, numeric = [s.sockets[0].getsockname()[1] for s in listeners]
        group = f"{local}|localhost:{dns}|127.0.0.1:{numeric}|{local}"
        for role in ("server", "client"):
            peer = lab.start(role, sessions=1, target=group)
            stack.push_async_callback(lab.stop, peer)
        await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                           and lab.status()["current_carriers"] == 1)
        for _ in range(12):
            await lab.transfer(8192)
        assert hits == Counter({local: 6, dns: 3, numeric: 3}), hits
        print("mixed backend rotation", hits)

        for listener in (listeners[0], listeners[2]):
            listener.close()
            await listener.wait_closed()
        hits.clear()
        await a.gather(*(lab.transfer(32768) for _ in range(12)))
        assert hits == Counter({dns: 12}), hits
        print("concurrent DNS fallback", hits)


if __name__ == "__main__":
    a.run(route_failure_sampling())
    a.run(remaining_upgrade_budget())
    a.run(manual_probe())
    a.run(a.wait_for(loopback_rotation(), 30))
    a.run(a.wait_for(mixed_backend_rotation(), 30))
    a.run(a.wait_for(target_preludes(), 45))
    a.run(routes())
    a.run(probe())
