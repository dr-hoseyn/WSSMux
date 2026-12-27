"""One live control, bounded users and atomic credential reload on loopback."""
import asyncio as a
import hashlib
import json
import os
import secrets
import signal
import ssl
import subprocess

import lab


def status():
    return json.loads((lab.ROOT / "server.json").read_text())


async def exchange(reader, writer):
    writer.write(b"alive")
    await writer.drain()
    assert await a.wait_for(reader.readexactly(5), 4) == b"alive"


async def expect_closed(reader, seconds=4):
    try:
        assert not await a.wait_for(reader.read(1), seconds)
    except (ConnectionResetError, ssl.SSLEOFError):
        pass


async def expect_rejected(host, port, local_addr=None):
    rejected = status()["rejected_users"]
    try:
        reader, writer = await a.open_connection(host, port, local_addr=local_addr)
    except ConnectionResetError:
        # A fast refusal can reset the socket before connect() is polled.
        pass
    else:
        try:
            await expect_closed(reader)
        finally:
            writer.close()
    await lab.wait_for(lambda: status()["rejected_users"] > rejected)


async def wait_users(count):
    await lab.wait_for(lambda: status()["connections"] == count
                       and status()["live_lanes"] == count
                       and lab.status()["connections"] == count)


async def probe_exit(path):
    process = await a.create_subprocess_exec(lab.BIN, "probe", "--config", path)
    return await a.wait_for(process.wait(), 10)


async def handshake_during_rotation(server, cfg, context, expected_reload):
    # Complete TLS using the old credential snapshot, then pause before the
    # upgrade is complete. A rejected or cancelled handshake must close.
    async with a.timeout(12):
        blocked, wire = await a.open_connection(
            lab.HOST, lab.HUB, ssl=context, server_hostname="test.local")
        try:
            wire.write(b"GET /probe HTTP/1.1\r\n")
            await wire.drain()
            old_key = lab.ROOT / "old-rotation-token"
            old_key.write_text(lab.TOKEN)
            old_key.chmod(0o600)
            old_cfg = lab.ROOT / "old-rotation.toml"
            old_cfg.write_text(cfg.read_text().replace(str(lab.KEY), str(old_key)))
            racing = await a.gather(*(a.create_subprocess_exec(
                lab.BIN, "probe", "--config", old_cfg) for _ in range(4)))
            lab.KEY.write_text(secrets.token_hex(32))
            server.send_signal(signal.SIGHUP)
            await lab.wait_for(lambda: status()["reload_ok"] == expected_reload)
            await expect_closed(blocked, seconds=2)
            await a.gather(*(process.wait() for process in racing))
            results = await a.gather(*(probe_exit(old_cfg) for _ in range(4)))
            assert all(result != 0 for result in results), results
            assert await probe_exit(cfg) == 0
        finally:
            wire.close()


async def rotate(server, client, reader, writer):
    cert = lab.ROOT / "valid.der"
    key = lab.ROOT / "valid-key.der"
    original = cert.read_bytes(), key.read_bytes()
    cfg = lab.ROOT / "client.toml"
    probe = lab.ROOT / "rotated.toml"

    async def verify(path, expected):
        assert (await probe_exit(path) == 0) == expected

    try:
        # A failed reload must leave the previous credentials usable.
        lab.KEY.write_text("")
        server.send_signal(signal.SIGHUP)
        await lab.wait_for(lambda: status()["reload_rejected"] == 1)
        lab.KEY.write_text(lab.TOKEN)
        await exchange(reader, writer)
        await verify(cfg, True)
        for path in (cert, key):
            path.write_bytes((lab.ROOT / path.name.replace("valid", "renewed")).read_bytes())
        server.send_signal(signal.SIGHUP)
        await lab.wait_for(lambda: status()["reload_ok"] == 1)
        await exchange(reader, writer)
        await verify(cfg, False)  # previous pin
        probe.write_text(cfg.read_text().replace(hashlib.sha256(original[0]).hexdigest(),
                                                  hashlib.sha256(cert.read_bytes()).hexdigest()))
        await verify(probe, True)
        lab.KEY.write_text(secrets.token_hex(32))
        await verify(probe, False)
        lab.KEY.write_text(lab.TOKEN)
        before = lab.status()["restart_id"]
        cfg.write_text(probe.read_text())
        client.send_signal(signal.SIGHUP)
        await lab.wait_for(lambda: lab.status()["reload_ok"] == 1)
        assert lab.status()["restart_id"] != before
        await verify(cfg, True)
        await exchange(reader, writer)

        # Renew without SIGHUP while unrelated configuration is staged.
        context = ssl.create_default_context(
            cadata=ssl.DER_cert_to_PEM_cert((lab.ROOT / "root.der").read_bytes()))
        server_cfg = lab.ROOT / "server.toml"
        active_config = server_cfg.read_text()
        try:
            server_cfg.write_text(active_config + "\n# unfinished settings\nworkers =\n")
            lab.KEY.write_text("")
            for path, data in zip((cert, key), original, strict=True):
                path.write_bytes(data)
            deadline = lab.NOW() + 40
            while lab.NOW() < deadline:
                _, tls = await a.wait_for(a.open_connection(
                    lab.HOST, lab.HUB, ssl=context, server_hostname="test.local"), 4)
                presented = tls.get_extra_info("ssl_object").getpeercert(binary_form=True)
                tls.close()
                await tls.wait_closed()
                if presented == original[0]:
                    break
                await a.sleep(1)
            else:
                raise AssertionError("certificate renewal was blocked by staged configuration")
            assert status()["reload_ok"] == 1
            assert status()["reload_rejected"] == 1
            await exchange(reader, writer)
        finally:
            server_cfg.write_text(active_config)
            lab.KEY.write_text(lab.TOKEN)

        # A token change revokes old streams and sessions without replacing
        # the listening process. The client must reload before reconnecting.
        original_pin = hashlib.sha256(original[0]).hexdigest()
        cfg.write_text(cfg.read_text().replace(hashlib.sha256(
            (lab.ROOT / "renewed.der").read_bytes()).hexdigest(), original_pin))
        pid = status()["pid"]
        await handshake_during_rotation(server, cfg, context, expected_reload=2)
        await expect_closed(reader)
        await lab.wait_for(lambda: not status()["peer"] and not status()["carriers"])
        client.send_signal(signal.SIGHUP)
        await lab.wait_for(lambda: lab.status()["reload_ok"] == 2)
        await lab.ready("new token")
        assert status()["pid"] == pid
    finally:
        cert.write_bytes(original[0])
        key.write_bytes(original[1])
        lab.KEY.write_text(lab.TOKEN)


async def main():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        server = lab.start("server", users_per_ip=1, users_per_map=1,
                           map_sources=[lab.HOST])
        try:
            client = lab.start("client", health=False)
            try:
                await lab.ready("admission")
                await lab.wait_for(lambda: status()["peer"] and not status()["connections"])
                if os.name == "posix":
                    await expect_rejected(
                        lab.HOST, lab.USER, local_addr=("127.0.0.2", 0))
                reader, writer = await a.open_connection(lab.HOST, lab.USER)
                try:
                    await exchange(reader, writer)
                    await expect_rejected(lab.HOST, lab.USER)
                    cfg = lab.ROOT / "other.toml"
                    cfg.write_text((lab.ROOT / "client.toml").read_text().replace(
                        "client.json", "other.json"))
                    peer = status()["peer"]
                    duplicate = subprocess.Popen([lab.BIN, "client", "--config", cfg])
                    try:
                        await a.sleep(2)
                        assert duplicate.poll() is None
                        assert status()["peer"] == peer and status()["reconnects"] == 0
                        await exchange(reader, writer)
                    finally:
                        await lab.stop(duplicate)
                    if os.name == "posix":
                        await rotate(server, client, reader, writer)
                finally:
                    writer.close()
                await lab.ready("slot returned")
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def mapping_isolation():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        ports = (lab.USER, lab.FIRST, lab.SECOND, lab.V4)
        server = lab.start("server", limit=4, sessions=2, per=4,
                           extra_maps=[f"{lab.HOST}:{port}={lab.TARGET_ADDR}" for port in ports[1:]])
        try:
            client = lab.start("client", limit=4, sessions=2, per=4)
            try:
                await lab.ready("mapping isolation")
                await lab.wait_for(lambda: not status()["connections"])
                held = []

                async def connect(port, accepted=True):
                    if not accepted:
                        await expect_rejected(lab.HOST, port)
                        return
                    reader, writer = await a.open_connection(lab.HOST, port)
                    held.append(writer)
                    await exchange(reader, writer)
                    return writer

                try:
                    first = [await connect(ports[0]) for _ in range(2)]
                    await connect(ports[0], accepted=False)
                    for _ in range(2):
                        await connect(ports[1])
                    # The cap protects against one busy mapping. The first
                    # two combined can still fill the shared budget.
                    await connect(ports[2], accepted=False)
                    await connect(ports[3], accepted=False)
                    for writer, port in zip(first, ports[2:]):
                        await wait_users(4)
                        writer.close()
                        await wait_users(3)
                        await connect(port)
                finally:
                    for writer in held:
                        writer.close()
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def proxy_sources():
    async def proxy(reader, writer, destination):
        async def copy(source, sink):
            while data := await source.read(65536):
                sink.write(data)
                await sink.drain()

        try:
            upstream, connection = await a.open_connection(
                lab.HOST, destination, local_addr=("127.0.0.2", 0))
            try:
                tasks = [a.create_task(copy(reader, connection)),
                         a.create_task(copy(upstream, writer))]
                _, pending = await a.wait(tasks, return_when=a.FIRST_COMPLETED)
                for task in pending:
                    task.cancel()
                await a.gather(*tasks, return_exceptions=True)
            finally:
                connection.close()
        finally:
            writer.close()

    async with (
        await a.start_server(lab.echo, lab.HOST, lab.TARGET),
        await a.start_server(lambda r, w: proxy(r, w, lab.USER), lab.HOST, lab.V4),
        await a.start_server(lambda r, w: proxy(r, w, lab.FIRST), lab.HOST, lab.DEAD),
    ):
        server = lab.start(
            "server", limit=4, sessions=2, per=4, listen=f"0.0.0.0:{lab.USER}",
            extra_maps=[f"0.0.0.0:{lab.FIRST}={lab.TARGET_ADDR}",
                        f"[::1]:{lab.SECOND}={lab.TARGET_ADDR}"],
            map_sources=["::ffff:127.0.0.2", "::1"],
        )
        try:
            client = lab.start("client", limit=4, sessions=2, per=4)
            try:
                await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                                   and status()["carriers"] > 0)
                held = []

                async def connect(host, port, source=None, accepted=True):
                    local = None if source is None else (source, 0)
                    if not accepted:
                        await expect_rejected(host, port, local_addr=local)
                        return
                    reader, writer = await a.open_connection(host, port, local_addr=local)
                    held.append(writer)
                    await exchange(reader, writer)
                    return writer

                try:
                    before = status()
                    await connect(lab.HOST, lab.USER, "127.0.0.3", accepted=False)
                    denied = status()
                    assert denied["map_source_rejected"] == before["map_source_rejected"] + 1, denied
                    assert denied["capacity_rejected"] == before["capacity_rejected"], denied
                    first = await connect(lab.HOST, lab.V4, "127.0.0.3")
                    await connect(lab.HOST, lab.DEAD, "127.0.0.4")
                    # The proxy gives distinct clients one visible IP, as a
                    # NAT does. The budget counts that IP across both maps.
                    await connect(lab.HOST, lab.DEAD, "127.0.0.5", accepted=False)
                    capped = status()
                    assert capped["map_source_rejected"] == denied["map_source_rejected"], capped
                    assert capped["capacity_rejected"] == denied["capacity_rejected"] + 1, capped
                    assert capped["rejected_users"] == before["rejected_users"] + 2, capped
                    await connect("::1", lab.SECOND)
                    await wait_users(3)
                    first.close()
                    await wait_users(2)
                    await connect(lab.HOST, lab.DEAD, "127.0.0.5")
                finally:
                    for writer in held:
                        writer.close()
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


if __name__ == "__main__":
    a.run(mapping_isolation())
    if os.name == "posix":
        a.run(proxy_sources())
    a.run(main())
