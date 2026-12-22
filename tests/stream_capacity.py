"""Exercise a two-slot receiver with real peers and a single data carrier."""
import asyncio as a

import lab
from generations import echo, status


async def admission_ready(role, expected):
    proc = await a.create_subprocess_exec(
        lab.BIN, "ready", "--config", lab.ROOT / (role + ".toml"),
        stdout=a.subprocess.DEVNULL)
    assert (await a.wait_for(proc.wait(), 6) == 0) == expected


async def run():
    route = lab.Route()
    async with await a.start_server(route.accept, lab.HOST, lab.V4), \
               await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        server = lab.start("server", sessions=1)
        try:
            client = lab.start("client", hub=f"{lab.HOST}:{lab.V4}", sessions=1, limit=2, per=2)
            try:
                await lab.ready("one carrier")
                pairs = []
                try:
                    for _ in range(2):
                        pair = await a.open_connection(lab.HOST, lab.USER)
                        pairs.append(pair)
                        assert await echo(pair, b"before")
                    await lab.wait_for(lambda: status("client")["connections"] == 2)
                    await lab.wait_for(lambda: status("server")["connections"] == 2)
                    await admission_ready("client", False)
                    links = tuple(route.links)
                    assert len(links) == 2

                    async def extra():
                        try:
                            await lab.transfer(64)
                        except (ConnectionError, EOFError):
                            return
                        raise AssertionError("excess stream succeeded")

                    await a.wait_for(extra(), 5)
                    retained = await a.gather(*(echo(pair, b"after") for pair in pairs))
                    print("original users retained", sum(retained), flush=True)
                    assert all(retained)
                    assert tuple(route.links) == links
                    _, released = pairs.pop()
                    released.close()
                    await lab.wait_for(lambda: status("client")["connections"] == 1
                                       and status("client")["streams"] == 1)

                    async def contend():
                        pair = await a.open_connection(lab.HOST, lab.USER)
                        pairs.append(pair)
                        return await echo(pair, b"contender")

                    admitted = await a.gather(*(contend() for _ in range(4)))
                    assert sum(admitted) == 1, admitted
                    assert await echo(pairs[0], b"retained")
                    print("one free slot admitted one of four concurrent requests", flush=True)
                finally:
                    for _, writer in pairs:
                        writer.close()
                await lab.ready("slots released")
                await lab.wait_for(lambda: all(status(role)["connections"] == 0
                                               for role in ("server", "client")))
                await admission_ready("client", True)
                await admission_ready("server", True)
                assert tuple(route.links) == links
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


if __name__ == "__main__":
    a.run(a.wait_for(run(), 50))
