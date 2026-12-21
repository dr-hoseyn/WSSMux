"""Loopback control loss with eight live users and optional previous binaries."""
import asyncio as a
import json
import sys
import time

import lab


async def settled(generation, carriers, users):
    async with a.timeout(12):
        while True:
            states = [json.loads((lab.ROOT / (role + ".json")).read_text())
                      for role in ("server", "client")]
            if (states[1]["reconnects"] == generation - 1
                    and all(s["carriers"] == carriers and s["connections"] == users
                            and s["streams"] == users for s in states)):
                print("generation", generation, "carriers per peer", carriers,
                      "streams per peer", users, flush=True)
                return
            await a.sleep(.05)


async def echo(pair, payload):
    reader, writer = pair
    try:
        writer.write(payload)
        await writer.drain()
        received = await a.wait_for(reader.readexactly(len(payload)), 4)
    except (ConnectionError, EOFError):
        return False
    assert received == payload
    return True


async def survivors(pairs, label):
    results = await a.gather(*(echo(pair, f"{label}-{i}".encode())
                               for i, pair in enumerate(pairs)))
    print(label, "survived", sum(results), "lost", len(results) - sum(results), flush=True)
    return sum(results)


async def exercise(route, label, server_binary, client_binary, double_cut):
    print("PAIR", label, flush=True)
    server = lab.start("server", sessions=2, pool=2, version="2", binary=server_binary)
    client = None
    pairs = []
    try:
        client = lab.start("client", hub=f"{lab.HOST}:{lab.V4}", sessions=2, pool=2,
                           version="2", binary=client_binary)
        await lab.ready(label)
        await settled(1, 2, 0)
        for _ in range(8):
            pairs.append(await a.open_connection(lab.HOST, lab.USER))
        assert await survivors(pairs, "before") == 8
        await settled(1, 2, 8)
        assert len(route.links) == 3
        first, *data = route.links
        began = time.monotonic()
        first.close()
        if double_cut:
            await settled(2, 4, 8)
            assert await survivors(pairs, "cut-1") == 8
            await lab.ready("generation-2")
            await settled(2, 4, 8)
            # Original data paths precede the new control and its two paths.
            assert route.links[:2] == data and len(route.links) == 5
            elapsed = time.monotonic() - began
            assert elapsed < 60
            print("second cut after", round(elapsed, 3), "seconds", flush=True)
            route.links[2].close()
            await settled(3, 2, 0)
            # Replacing the sole retiring JoinSet cancels every generation-1 relay.
            assert await survivors(pairs, "cut-2") == 0
        else:
            await settled(2, 2, 0)
            assert await survivors(pairs, "cut-1") == 0
        await lab.ready("fresh")
        await a.wait_for(lab.transfer(131073), 5)
    finally:
        for _, writer in pairs:
            writer.close()
        if client:
            await lab.stop(client)
        await lab.stop(server)
    await lab.wait_for(lambda: not route.links)


async def main():
    route = lab.Route()
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET), \
               await a.start_server(route.accept, lab.HOST, lab.V4):
        await exercise(route, "current/current", lab.BIN, lab.BIN, True)
        for previous in sys.argv[1:]:
            await exercise(route, f"server={previous}", previous, lab.BIN, False)
            await exercise(route, f"client={previous}", lab.BIN, previous, False)


if __name__ == "__main__":
    a.run(a.wait_for(main(), 150))
