"""Verify striped byte order, half-close and one-sided fallback."""
import asyncio as a
import json
import os

import lab


async def exercise(server_offer, client_offer, pool, up_server=False, up_client=False):
    os.environ["WSSMUX_STRIPE"] = str(int(server_offer))
    server = lab.start("server", version="2", sessions=4, stripe_upload=up_server, probe_payload=up_server)
    try:
        await a.sleep(.2)
        os.environ["WSSMUX_STRIPE"] = str(int(client_offer))
        client = lab.start("client", version="2", sessions=4, pool=pool, stripe_upload=up_client, probe_payload=up_client, health=up_client)
        try:
            status = lab.ROOT / "server.json"

            async def wait_for(check):
                for _ in range(120):
                    if status.exists() and check(json.loads(status.read_text())):
                        return
                    await a.sleep(.1)
                raise AssertionError(status.read_text())

            await wait_for(lambda s: s["carriers"] >= pool)
            config = json.loads(status.read_text())
            assert not config['load_aware'] and not config['stripe_adaptive']
            expected = server_offer and client_offer and pool > 1
            sizes = (1, 65535, 65536, 65537, 131072, 131073, 1048591)
            for count, size in enumerate(sizes, 1):
                await a.wait_for(lab.transfer(size), 10)
                if expected:
                    # TCP EOF can precede the release of the companion lane.
                    # Check each idle-pool transfer before starting the next.
                    await wait_for(lambda s: s["striped"] == count
                                   and s["streams"] == s["connections"] == 0)
            await a.wait_for(a.gather(*(lab.transfer(262147 + i) for i in range(8))), 20)
            await a.sleep(1.2)
            if not (server_offer and client_offer):
                assert json.loads(status.read_text())["striped"] == 0
            await wait_for(lambda s: s["streams"] == s["connections"] == 0)
            duplex = json.loads(status.read_text())["duplex"]
            if up_server and up_client and expected:
                assert duplex >= 7
            else:
                assert duplex == 0
            if up_client:
                await lab.wait_for(lambda: lab.status().get("health"))
                sample = lab.status()["health"][0]["sample"]
                assert sample["reachable"]
                assert (sample["probe_transfer_ms"] is not None) == up_server
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


async def last_permit():
    os.environ["WSSMUX_STRIPE"] = "1"
    server = lab.start("server", version="2", sessions=2)
    try:
        await a.sleep(.2)
        client = lab.start("client", version="2", sessions=2, pool=2, limit=1)
        try:
            status = lab.ROOT / "server.json"
            await lab.wait_for(lambda: status.exists() and
                               json.loads(status.read_text())["carriers"] == 2)
            assert json.loads(status.read_text())["agreed_limit"] == 1
            await a.wait_for(lab.transfer(131073), 10)
            await a.sleep(1.2)
            assert json.loads(status.read_text())["striped"] == 0
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


async def cut_carrier(spread=False, protocol="wssmux"):
    os.environ["WSSMUX_STRIPE"] = "1"
    route, alternate = lab.Route(), lab.Route()
    async with await a.start_server(route.accept, lab.HOST, 0) as proxy, \
               await a.start_server(alternate.accept, lab.HOST, 0) as backup:
        address = f"{lab.HOST}:{proxy.sockets[0].getsockname()[1]}"
        server = lab.start("server", version="2", sessions=2, protocol=protocol)
        try:
            await a.sleep(.2)
            other = f"{lab.HOST}:{backup.sockets[0].getsockname()[1]}"
            client = lab.start("client", hub=address, version="2", sessions=2, pool=2,
                               backups=[other] if spread else [], spread_routes=spread,
                               protocol=protocol)
            try:
                status = lab.ROOT / "server.json"
                await lab.wait_for(lambda: status.exists() and
                                   json.loads(status.read_text())["carriers"] == 2)
                reader, writer = await a.open_connection(lab.HOST, lab.USER)
                try:
                    writer.write(b"hello")
                    await writer.drain()
                    assert await a.wait_for(reader.readexactly(5), 5) == b"hello"
                    await lab.wait_for(lambda: json.loads(status.read_text())["striped"] == 1)
                    if spread:
                        assert len(route.links) == 2 and len(alternate.links) == 1
                        alternate.cut()
                    else:
                        assert len(route.links) == 3
                        route.links[-1].close()
                    # Cross several stripe boundaries on the same TCP endpoints.
                    data = os.urandom(524289)
                    writer.write(data)
                    await writer.drain()
                    writer.write_eof()
                    assert await a.wait_for(reader.readexactly(len(data)), 12) == data
                    assert await a.wait_for(reader.read(1), 5) == b""
                    await lab.wait_for(lambda: lab.status()["carrier_resumes"] >= 1)
                finally:
                    writer.close()
                await lab.ready(f"{protocol} striped carrier loss")
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def adaptive(pool, load_aware=False):
    os.environ["WSSMUX_STRIPE"] = "1"

    async def download(reader, writer):
        try:
            bulk = await reader.readexactly(1) == b"B"
            writer.write(b"a")
            await writer.drain()
            if bulk:
                await a.sleep(.35)
                writer.write(b"b" * (2 << 20))
                await writer.drain()
        finally:
            writer.close()

    async with await a.start_server(download, lab.HOST, lab.TARGET):
        server = lab.start("server", version="2", sessions=pool, stripe_adaptive=True,
                           load_aware=load_aware)
        try:
            await a.sleep(.2)
            client = lab.start("client", version="2", sessions=pool, pool=pool)
            try:
                status = lab.ROOT / "server.json"
                await lab.wait_for(lambda: status.exists() and
                                   json.loads(status.read_text())["carriers"] == pool)
                config = json.loads(status.read_text())
                assert config["load_aware"] is load_aware and config["stripe_adaptive"]
                for command in (b"s", b"B", b"B", b"B", b"B", b"s", b"s"):
                    reader, writer = await a.open_connection(lab.HOST, lab.USER)
                    try:
                        writer.write(command)
                        writer.write_eof()
                        expected = b"a" + (b"b" * (2 << 20) if command == b"B" else b"")
                        assert await a.wait_for(reader.read(), 10) == expected
                    finally:
                        writer.close()
                        await writer.wait_closed()
                await a.sleep(1.3)
                # After three sustained responses the next request can pair.
                # A short response clears eligibility. Keep one spare idle.
                assert json.loads(status.read_text())["striped"] == int(pool >= 3)
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def adaptive_paced():
    """Measure slower application endpoints over an unshaped carrier."""
    os.environ["WSSMUX_STRIPE"] = "1"
    block = b"b" * (64 * 1024)
    sizes = {b"source": 16, b"sink": 128, b"upload": 16}

    async def download(reader, writer):
        try:
            mode = (await reader.readline()).strip()
            if mode == b"upload":
                assert await reader.read() == block * sizes[mode]
                writer.write(b"ok")
                await writer.drain()
                return
            for index in range(sizes.get(mode, 0)):
                if mode == b"source" and index:
                    await a.sleep(.55)
                writer.write(block)
                await writer.drain()
        finally:
            writer.close()

    async def transfer(mode):
        reader, writer = await a.open_connection(lab.HOST, lab.USER)
        try:
            started = lab.NOW()
            writer.write(mode + b"\n")
            if mode == b"upload":
                for index in range(sizes[mode]):
                    if index:
                        await a.sleep(.55)
                    writer.write(block)
                    await writer.drain()
            writer.write_eof()
            if mode == b"sink":
                assert await reader.readexactly(1) == block[:1]
                await a.sleep(9.5)
                expected = (block * sizes[mode])[1:]
            elif mode == b"upload":
                expected = b"ok"
            else:
                expected = block * sizes.get(mode, 0)
            assert await a.wait_for(reader.read(), 20) == expected
            return lab.NOW() - started
        finally:
            writer.close()
            await writer.wait_closed()

    async with await a.start_server(download, lab.HOST, lab.TARGET):
        server = lab.start("server", version="2", sessions=4, stripe_adaptive=True,
                           stripe_upload=True)
        try:
            await a.sleep(.2)
            client = lab.start("client", version="2", sessions=4, pool=4, stripe_upload=True)
            try:
                status = lab.ROOT / "server.json"
                await lab.wait_for(lambda: status.exists() and
                                   json.loads(status.read_text())["carriers"] == 4)
                counts = []
                previous = 0
                for mode in (b"source", b"sink", b"upload"):
                    elapsed = await transfer(mode)
                    await transfer(b"probe")
                    await a.sleep(1.3)
                    paired = json.loads(status.read_text())["striped"]
                    counts.append(paired - previous)
                    previous = paired
                    mib_per_s = len(block) * sizes[mode] / (1024 ** 2) / elapsed
                    print(f"{mode.decode()} paced: {elapsed:.2f} s, {mib_per_s:.2f} MiB/s, "
                          f"{counts[-1]} follow-up pairs")
                return counts
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def uploads(first):
    os.environ["WSSMUX_STRIPE"] = "1"
    payload = os.urandom(2 << 20)

    async def sink(reader, writer):
        try:
            if await reader.read() == payload:
                writer.write(b"ok")
                await writer.drain()
        finally:
            writer.close()

    async with await a.start_server(sink, lab.HOST, lab.TARGET):
        server = lab.start("server", version="2", sessions=4, stripe_adaptive=True,
                           stripe_first=first, stripe_upload=True)
        try:
            await a.sleep(.2)
            client = lab.start("client", version="2", sessions=4, pool=4, stripe_upload=True)
            try:
                status = lab.ROOT / "server.json"
                await lab.wait_for(lambda: status.exists() and
                                   json.loads(status.read_text())["carriers"] == 4)
                for _ in range(1 if first else 4):
                    reader, writer = await a.open_connection(lab.HOST, lab.USER)
                    try:
                        writer.write(payload[:1024])
                        await writer.drain()
                        await a.sleep(.4)
                        writer.write(payload[1024:])
                        writer.write_eof()
                        assert await a.wait_for(reader.read(), 10) == b"ok"
                    finally:
                        writer.close()
                        await writer.wait_closed()
                await lab.wait_for(lambda: json.loads(status.read_text())["duplex"] == 1)
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def main():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        for case in [(True, True, 2), (True, False, 2), (False, True, 2), (True, True, 1)]:
            await exercise(*case)
            print("ok", case)
        for offers in [(True, True), (True, False), (False, True)]:
            await exercise(True, True, 2, *offers)
            print("upload and probe", offers)
        await last_permit()
        await cut_carrier()
        await cut_carrier(spread=True)
        await cut_carrier(spread=True, protocol="wsmux")
    for pool in (2, 4):
        await adaptive(pool)
    await adaptive(4, load_aware=True)
    assert await adaptive_paced() == [0, 0, 0]
    await uploads(True)
    await uploads(False)


if __name__ == "__main__":
    a.run(main())
