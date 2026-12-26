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


async def rotate(server, client, reader, writer):
    cert = lab.ROOT / "valid.der"
    key = lab.ROOT / "valid-key.der"
    original = cert.read_bytes(), key.read_bytes()
    cfg = lab.ROOT / "client.toml"
    probe = lab.ROOT / "rotated.toml"

    async def verify(path, expected):
        p = await a.create_subprocess_exec(lab.BIN, "probe", "--config", path)
        assert (await a.wait_for(p.wait(), 10) == 0) == expected

    try:
        # A failed reload must leave the previous credentials usable.
        lab.KEY.write_text("")
        server.send_signal(signal.SIGHUP)
        await lab.wait_for(lambda: status()["reload_rejected"] == 1)
        lab.KEY.write_text(lab.TOKEN)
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

        # Renew without SIGHUP. Existing traffic and explicit reload counters
        # stay intact. The new TLS handshake must present the original leaf.
        context = ssl.create_default_context(
            cadata=ssl.DER_cert_to_PEM_cert((lab.ROOT / "root.der").read_bytes()))
        for path, data in zip((cert, key), original):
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
            raise AssertionError("certificate was not automatically reloaded")
        assert status()["reload_ok"] == 1
        assert status()["reload_rejected"] == 1
        await exchange(reader, writer)

        # A token change revokes old streams and sessions without replacing
        # the listening process. The client must reload before reconnecting.
        original_pin = hashlib.sha256(original[0]).hexdigest()
        cfg.write_text(cfg.read_text().replace(hashlib.sha256(
            (lab.ROOT / "renewed.der").read_bytes()).hexdigest(), original_pin))
        pid = status()["pid"]
        lab.KEY.write_text(secrets.token_hex(32))
        server.send_signal(signal.SIGHUP)
        await lab.wait_for(lambda: status()["reload_ok"] == 2)
        try:
            assert not await a.wait_for(reader.read(1), 4)
        except ConnectionResetError:
            pass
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
                    rejected_count = status()["rejected_users"]
                    denied, sock = await a.open_connection(
                        lab.HOST, lab.USER, local_addr=("127.0.0.2", 0))
                    try:
                        assert not await a.wait_for(denied.read(1), 2)
                    except ConnectionResetError:
                        pass
                    finally:
                        sock.close()
                    await lab.wait_for(lambda: status()["rejected_users"] > rejected_count)
                reader, writer = await a.open_connection(lab.HOST, lab.USER)
                try:
                    await exchange(reader, writer)
                    other, rejected = await a.open_connection(lab.HOST, lab.USER)
                    try:
                        assert not await a.wait_for(other.read(1), 2)
                    except ConnectionResetError:
                        pass
                    finally:
                        rejected.close()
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
        server = lab.start("server", limit=4, sessions=2, per=4,
                           extra_maps=[f"{lab.HOST}:{lab.FIRST}={lab.TARGET_ADDR}"])
        try:
            client = lab.start("client", limit=4, sessions=2, per=4)
            try:
                await lab.ready("mapping isolation")
                await lab.wait_for(lambda: not status()["connections"])
                held = []
                try:
                    for _ in range(2):
                        reader, writer = await a.open_connection(lab.HOST, lab.USER)
                        held.append(writer)
                        await exchange(reader, writer)
                    reader, writer = await a.open_connection(lab.HOST, lab.USER)
                    held.append(writer)
                    try:
                        assert not await a.wait_for(reader.read(1), 2)
                    except ConnectionResetError:
                        pass
                    reader, writer = await a.open_connection(lab.HOST, lab.FIRST)
                    held.append(writer)
                    await exchange(reader, writer)
                finally:
                    for writer in held:
                        writer.close()
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


if __name__ == "__main__":
    a.run(mapping_isolation())
    a.run(main())
