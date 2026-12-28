"""Loopback WSSMux admission regression. Run fixtures/generate.sh before use."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
import time

HOST = "127.0.0.1"


def port():
    with socket.socket() as sock:
        sock.bind((HOST, 0))
        return sock.getsockname()[1]


async def until(check, seconds=10):
    async with asyncio.timeout(seconds):
        while not (value := check()):
            await asyncio.sleep(.025)
        return value


async def run(binary, baseline, pki, tmp):
    hub, gate, plain = port(), port(), port()
    processes, files, servers = [], [], []
    held = asyncio.Event()
    release = asyncio.Event()
    release.set()
    next_control = True
    control_uplink = None
    controls = []
    half_closed = 0

    async def proxy(reader, writer):
        nonlocal next_control, control_uplink
        upstream = None
        tasks = []
        try:
            control = next_control
            if control:
                next_control = False
            else:
                await release.wait()
            remote, upstream = await asyncio.open_connection(HOST, hub)

            if control:
                controls.append(writer.get_extra_info("sockname")[0])
                control_uplink = upstream

            async def pump(src, dst):
                while data := await src.read(65536):
                    dst.write(data)
                    await dst.drain()

            tasks = [asyncio.create_task(pump(reader, upstream)),
                     asyncio.create_task(pump(remote, writer))]
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        except OSError:
            pass
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if upstream:
                upstream.close()
            writer.close()

    async def plain_backend(reader, writer):
        nonlocal half_closed
        try:
            assert await reader.readexactly(1) == b"a"
            writer.write(b"a")
            await writer.drain()
            assert await reader.read(1) == b""
            half_closed += 1
            await held.wait()
        finally:
            writer.close()

    async def echo(reader, writer):
        try:
            data = await reader.readexactly(4)
            writer.write(data)
            await writer.drain()
        finally:
            writer.close()

    pem = tmp / "cert.pem"
    pem.write_text(ssl.DER_cert_to_PEM_cert((pki / "valid.der").read_bytes()))
    server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_tls.load_cert_chain(pem, pki / "valid.key")
    client_tls = ssl.create_default_context(cafile=str(pki / "root.pem"))
    token = tmp / "token"
    token.write_text(os.urandom(24).hex())
    token.chmod(0o600)
    plain_bind = port()

    async def launch(role, limit):
        cfg = dict(role=role, hub=f"{HOST}:{hub if role == 'server' else gate}",
                   token_file=str(token), sessions=2, pool=1, limit=limit, per=256,
                   version="2", status_file=str(tmp / f"{role}.json"))
        if role == "server":
            if not baseline:
                cfg["queue_limit"] = 136
                # This scenario deliberately saturates the shared budgets
                # through one listener, then checks the other listener.
                cfg["queue_per_map"] = 136
                cfg["users_per_map"] = limit
            cfg.update(cert=str(pem), key=str(pki / "valid.key"),
                       map=[f"{HOST}:8443={HOST}:{tls_port}", f"{HOST}:{plain_bind}={HOST}:{plain}"])
        else:
            cfg.update(name="test.local", ca=str(pki / "root.pem"),
                       backups=[f"[::1]:{gate}"], allow=[f"{HOST}:{tls_port}", f"{HOST}:{plain}"])
            if not baseline:
                cfg["primary_first"] = True
        config = tmp / f"{role}.toml"
        if not baseline:
            cfg["manual_tuning"] = True
        config.write_text("\n".join(f"{k} = {json.dumps(v)}" for k,v in cfg.items()))
        log = (tmp / f"{role}.log").open("a")
        files.append(log)
        proc = subprocess.Popen([binary, role, "--config", config], stdout=log, stderr=log)
        processes.append(proc)
        return proc

    def status():
        try:
            return json.loads((tmp / "server.json").read_text())
        except (OSError, ValueError):
            return {}

    async def tls():
        try:
            async with asyncio.timeout(18):
                reader, writer = await asyncio.open_connection(HOST, 8443, ssl=client_tls,
                                                              server_hostname="test.local")
                try:
                    writer.write(b"ping")
                    await writer.drain()
                    assert await reader.readexactly(4) == b"ping"
                    return "success"
                finally:
                    writer.close()
        except ConnectionResetError:
            return "reset"
        except (ssl.SSLError, OSError, EOFError) as exc:
            return type(exc).__name__

    def kill(proc):
        if proc.poll() is None:
            proc.kill()
            proc.wait(5)

    async def ready():
        await until(lambda: status().get("carriers", 0) > 0)

    try:
        servers.append(await asyncio.start_server(proxy, HOST, gate))
        servers.append(await asyncio.start_server(proxy, "::1", gate))
        servers.append(await asyncio.start_server(plain_backend, HOST, plain))
        backend = await asyncio.start_server(echo, HOST, 0, ssl=server_tls)
        servers.append(backend)
        tls_port = backend.sockets[0].getsockname()[1]
        server = await launch("server", 4)
        await until(lambda: status().get("pid") == server.pid)
        client = await launch("client", 4)
        await ready()
        sockets = [await asyncio.open_connection(HOST, plain_bind) for _ in range(4)]
        for reader, writer in sockets:
            writer.write(b"a")
            assert await reader.readexactly(1) == b"a"
            writer.write_eof()
        await until(lambda: half_closed == 4 and status().get("connections") == 4)
        full = await tls()
        assert full != "success"
        await until(lambda: status().get("rejected_users") == 1)
        start = time.monotonic()
        held.set()
        for reader, writer in sockets:
            assert await reader.read() == b""
            writer.close()
        after = await tls()
        assert after == "success", after
        print("capacity", full, "peak", 4, "after", after, "release_to_response_s",
              round(time.monotonic()-start, 3), flush=True)
        kill(client)
        kill(server)
        next_control = True
        server = await launch("server", 192)
        await until(lambda: status().get("pid") == server.pid)
        client = await launch("client", 192)
        await ready()
        assert await tls() == "success"
        kill(client)
        await until(lambda: status().get("peer") is None and status().get("carriers") == 0)
        if not baseline:
            assert await tls() != "success"
            await until(lambda: status().get("control_timeout") == 1)
            # The killed client may have left a final FIN unacknowledged.
            # Check that recovery releases its permits before measuring
            # queue occupancy for the next client.
            def released():
                snapshot = status()
                return (snapshot.get("recovering_carriers") == 0
                        and snapshot.get("carrier_slots_used") == 0
                        and snapshot.get("connections") == 0)
            await until(released, seconds=25)
        next_control = True
        release.clear()
        client = await launch("client", 192)
        await until(lambda: status().get("peer") and status().get("carriers") == 0)
        single_start = time.monotonic()
        single = await tls()
        assert single == "reset", single
        print("single control-up data-absent reset_s", round(time.monotonic()-single_start, 3), flush=True)
        if not baseline:
            await until(lambda: status().get("data_timeout") == 1)
        start = time.monotonic()
        requests = [asyncio.create_task(tls()) for _ in range(144)]
        peak = 0
        while time.monotonic()-start < 4.5:
            peak = max(peak, status().get("connections", 0))
            await asyncio.sleep(.05)
        if not baseline:
            assert peak == 136 and status()["queue_full"] == 8, (peak, status())
        opened = time.monotonic()
        release.set()
        results = await asyncio.gather(*requests)
        from collections import Counter
        fresh = await asyncio.gather(*(tls() for _ in range(24)))
        assert fresh.count("success") == 24
        assert results.count("success") == (0 if baseline else 136)
        assert peak == (144 if baseline else 136)
        assert status()["rejected_users"] == 0
        print("recovery", dict(Counter(results)), "peak", peak, "fresh", dict(Counter(fresh)),
              "gate_to_final_fresh_response_s", round(time.monotonic()-opened, 3),
              "burst_to_final_fresh_response_s", round(time.monotonic()-start, 3), flush=True)
        if not baseline:
            # Drop only the established control TCP route. Keep the same client running.
            next_control = True
            control_uplink.transport.abort()
            await until(lambda: len(controls) >= 4 and status().get("reconnects", 0) >= 2)
            await ready()
            assert controls[-1] == HOST and await tls() == "success"
            servers[0].close()
            next_control = True
            control_uplink.transport.abort()
            await until(lambda: controls[-1] == "::1" and status().get("reconnects", 0) >= 3)
            await ready()
            assert await tls() == "success"
            print("reconnected using IPv4 primary and then IPv6 backup", flush=True)
    finally:
        release.set()
        held.set()
        for proc in reversed(processes):
            kill(proc)
        for log in files:
            log.close()
        for listener in servers:
            listener.close()
            await listener.wait_closed()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument("--pki", type=Path, default=Path(__file__).resolve().parents[1]/"fixtures/lab-pki")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        try:
            asyncio.run(run(args.binary.resolve(), args.baseline, args.pki.resolve(), Path(folder)))
        except BaseException:
            for log in Path(folder).glob("*.log"):
                print(log.name, log.read_text()[-2000:])
            raise
