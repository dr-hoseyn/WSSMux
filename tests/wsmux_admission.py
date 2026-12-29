"""Reproduce the WSMux control failover race in an isolated Linux network namespace.

Run sh fixtures/generate.sh, then python3 tests/wsmux_admission.py /path/to/wssmux.
Requires Python 3.11+, IPv6 loopback and an open-file limit of at least 2048.
"""

import asyncio as a
import json
import os
import secrets
import ssl
import sys
import tempfile
from contextlib import AsyncExitStack, suppress
from pathlib import Path

HOST = "127.0.0.1"
PKI = Path(__file__).resolve().parents[1] / "fixtures/lab-pki"


async def pipe(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()


async def relay(reader, writer, connections, stalled, fault, triggered):
    upstream = None
    tasks = []
    try:
        # Accept TCP, then withhold the WSMux challenge on one route.
        header = await reader.readuntil(b"\r\n\r\n")
        if stalled.is_set():
            await reader.read()
            return
        remote, upstream = await a.open_connection(HOST, 28443)
        upstream.write(header)
        connections[upstream.get_extra_info("sockname")[1]] = (writer, upstream)
        if fault:
            writer.write(await remote.readuntil(b"\r\n\r\n"))
            await writer.drain()
            request = await reader.readuntil(b"\r\n\r\n")
            if (
                fault == "migrate"
                and triggered.is_set()
                and request.startswith(b"GET /probe ")
            ):
                await a.sleep(0.25)
            if request.startswith(b"GET /channel "):
                if fault == "slow":
                    triggered.set()
                    await a.sleep(0.9)
                elif fault == "maps":
                    upstream.write(request)
                    await upstream.drain()
                    response = await remote.readuntil(b"\r\n\r\n")
                    if b" 101 " not in response:
                        return
                    writer.write(response)
                    await writer.drain()
                    # Hold the first map frame until the client cancels.
                    await remote.readexactly(1)
                    triggered.set()
                    await reader.read()
                    return
            upstream.write(request)
            await upstream.drain()
        tasks = [
            a.create_task(pipe(reader, upstream)),
            a.create_task(pipe(remote, writer)),
        ]
        await a.wait(tasks, return_when=a.FIRST_COMPLETED)
    except (OSError, a.IncompleteReadError):
        pass
    finally:
        for task in tasks:
            task.cancel()
        await a.gather(*tasks, return_exceptions=True)
        writer.close()
        if upstream:
            connections.pop(upstream.get_extra_info("sockname")[1], None)
            # Delay remote close notification to model an in-flight open.
            await a.sleep(0.09)
            upstream.close()


async def echo(reader, writer):
    try:
        await pipe(reader, writer)
    except OSError:
        pass
    finally:
        writer.close()


async def exchange(reader, writer):
    data = os.urandom(128)
    writer.write(data)
    await writer.drain()
    assert await reader.readexactly(len(data)) == data


async def run(binary, tmp, scenario, manual):
    pem = tmp / "server.pem"
    pem.write_text(ssl.DER_cert_to_PEM_cert((PKI / "valid.der").read_bytes()))
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(pem, PKI / "valid.key")
    client = ssl.create_default_context(cafile=PKI / "root.pem")

    async def connect(port):
        return await a.open_connection(
            HOST, port, ssl=client, server_hostname="test.local"
        )

    async def probe(port):
        async with a.timeout(5):
            reader, writer = await connect(port)
            try:
                await exchange(reader, writer)
            finally:
                writer.close()

    progress = [0] * 24

    async def require_progress():
        before = progress.copy()
        async with a.timeout(5):
            while any(n <= old for n, old in zip(progress, before, strict=True)):
                for task in tasks:
                    if task.done():
                        task.result()
                        raise AssertionError("bulk stream exited")
                await a.sleep(0.025)

    async def bulk(port, index):
        reader, writer = await connect(port)
        try:
            while True:
                async with a.timeout(5):
                    await exchange(reader, writer)
                progress[index] += 1
                await a.sleep(0.025)
        finally:
            writer.close()

    token = tmp / "token"
    token.write_text(secrets.token_hex(32))
    token.chmod(0o600)
    stalls = [a.Event(), a.Event()]
    triggered = a.Event()
    if scenario == "slow":
        stalls[1].set()
    routes = [{}, {}]
    processes = []
    tasks = []
    async with AsyncExitStack() as stack:
        for n in range(4):
            await stack.enter_async_context(
                await a.start_server(echo, HOST, 29000 + n, ssl=server)
            )
        for i, host in enumerate([HOST, "::1"]):
            await stack.enter_async_context(
                await a.start_server(
                    lambda r, w, i=i: relay(
                        r,
                        w,
                        routes[i],
                        stalls[i],
                        scenario if i == 0 and scenario != "cuts" else None,
                        triggered,
                    ),
                    host,
                    28881 + i,
                )
            )
        try:
            for role in ["server", "client"]:
                config = tmp / role
                hub = "127.0.0.1:28443" if role == "server" else "127.0.0.1:28881"
                settings = f'role="{role}"\nprotocol="wsmux"\nhub="{hub}"\ntoken_file="token"\nstatus_file="{role}.json"\n'
                if manual:
                    settings += "manual_tuning=true\nsessions=512\n"
                    settings += (
                        "pool=64\n" if role == "client" else "queue_limit=2048\n"
                    )
                if role == "server":
                    settings += "map=" + json.dumps(
                        [
                            f"127.0.0.1:{28080 + j}=127.0.0.1:{29000 + j}"
                            for j in range(4)
                        ]
                    )
                else:
                    if scenario == "migrate":
                        settings += "interval=1\n"
                    if scenario != "cuts":
                        settings += "primary_first=true\n"
                    settings += 'backups=["[::1]:28882"]\nallow=' + json.dumps(
                        [f"127.0.0.1:{29000 + j}" for j in range(4)]
                    )
                config.write_text(settings)
                processes.append(
                    await a.create_subprocess_exec(
                        binary, role, "--config", role, cwd=tmp
                    )
                )
                await a.sleep(0.25)
            if scenario in {"slow", "maps"}:
                async with a.timeout(5):
                    await triggered.wait()
                await a.gather(probe(28080), probe(29000))
                print("PASS", scenario, flush=True)
                return
            async with a.timeout(20):
                while True:
                    with suppress(OSError, ValueError):
                        status = json.loads((tmp / "server.json").read_text())
                        if status.get("current_carriers", 0) >= (64 if manual else 24):
                            break
                    await a.sleep(0.1)
            tasks = [a.create_task(bulk(28080 + i % 4, i)) for i in range(24)]
            await require_progress()
            if scenario == "migrate":

                async def wait_on(addr):
                    async with a.timeout(20):
                        while True:
                            status = json.loads((tmp / "client.json").read_text())
                            if any(
                                r["addr"] == addr and r["streams"] >= len(tasks)
                                for r in status.get("route_load", [])
                            ):
                                return
                            await a.sleep(0.1)

                await wait_on("127.0.0.1:28881")
                triggered.set()
                await wait_on("[::1]:28882")
                await require_progress()
                await probe(28080)
                assert json.loads((tmp / "client.json").read_text())["reconnects"] == 0
                print("PASS live IPv6 migration", flush=True)
                # Retire the control generation without dropping its data sockets.
                peer = json.loads((tmp / "server.json").read_text())["peer"]
                port = int(peer.rsplit(":", 1)[1])
                active = next(i for i in range(2) if port in routes[i])
                routes[active][port][0].transport.abort()
                async with a.timeout(12):
                    while True:
                        state = json.loads((tmp / "client.json").read_text())
                        if state["reconnects"] and state["retiring_generations"] > 0:
                            break
                        await a.sleep(0.1)
                triggered.clear()
                stalls[1].set()
                await wait_on("127.0.0.1:28881")
                await require_progress()
                await probe(28080)
                print("PASS draining IPv6 to IPv4 migration", flush=True)
                return
            for trial in range(3):
                peer = json.loads((tmp / "server.json").read_text())["peer"]
                port = int(peer.rsplit(":", 1)[1])
                active = next(i for i in range(2) if port in routes[i])
                stalls[1 - active].set()
                local, _ = routes[active][port]
                local.transport.abort()

                async def pair(i):
                    await a.sleep(0.01 + i * 0.1)
                    await a.gather(probe(28080 + i % 4), probe(29000 + i % 4))

                await a.gather(*(pair(i) for i in range(10)))
                stalls[1 - active].clear()
                await a.sleep(2)
                await require_progress()
                print("PASS failover", trial + 1, flush=True)
        finally:
            for task in tasks:
                task.cancel()
            await a.gather(*tasks, return_exceptions=True)
            for process in processes:
                with suppress(ProcessLookupError):
                    process.terminate()
            for process in processes:
                try:
                    await a.wait_for(process.wait(), 4)
                except TimeoutError:
                    with suppress(ProcessLookupError):
                        process.kill()
                    await process.wait()


if __name__ == "__main__":
    for case in sys.argv[2:] or ["slow", "maps", "cuts", "migrate"]:
        if case not in {"slow", "maps", "cuts", "migrate"}:
            raise SystemExit("unknown test scenario")
        for manual_tuning in (True, False):
            print("manual" if manual_tuning else "defaults", case, flush=True)
            with tempfile.TemporaryDirectory() as directory:
                a.run(
                    run(
                        Path(sys.argv[1]).resolve(),
                        Path(directory),
                        case,
                        manual_tuning,
                    )
                )
