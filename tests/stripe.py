"""Verify striped byte order, half-close and one-sided fallback."""
import asyncio as a
import json
import os

import lab


async def exercise(server_offer, client_offer, pool):
    os.environ["WSSMUX_STRIPE"] = str(int(server_offer))
    server = lab.start("server", version="2", sessions=4)
    try:
        await a.sleep(.2)
        os.environ["WSSMUX_STRIPE"] = str(int(client_offer))
        client = lab.start("client", version="2", sessions=4, pool=pool)
        try:
            status = lab.ROOT / "server.json"

            async def wait_for(check):
                for _ in range(120):
                    if status.exists() and check(json.loads(status.read_text())):
                        return
                    await a.sleep(.1)
                raise AssertionError(status.read_text())

            await wait_for(lambda s: s["carriers"] >= pool)
            for size in (1, 65535, 65536, 65537, 131072, 131073, 1048591):
                await a.wait_for(lab.transfer(size), 10)
            expected = server_offer and client_offer and pool > 1
            if expected:
                await wait_for(lambda s: s["striped"] >= 7)
            await a.wait_for(a.gather(*(lab.transfer(262147 + i) for i in range(8))), 20)
            await a.sleep(1.2)
            if not (server_offer and client_offer):
                assert json.loads(status.read_text())["striped"] == 0
            await wait_for(lambda s: s["streams"] == s["connections"] == 0)
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


async def main():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        for case in [(True, True, 2), (True, False, 2), (False, True, 2), (True, True, 1)]:
            await exercise(*case)
            print("ok", case)


if __name__ == "__main__":
    a.run(main())
