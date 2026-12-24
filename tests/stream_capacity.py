"""Exercise fixed capacity and overlapping striped control generations."""
import asyncio as a
import os
from contextlib import AsyncExitStack

import lab
from generations import Route, echo, status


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
            client = lab.start("client", hub=f"{lab.HOST}:{lab.V4}", sessions=2, pool=2, limit=2, per=2)
            try:
                await lab.ready("one carrier")
                await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                                   and status("client")["agreed_sessions"] == 1
                                   and status("server")["agreed_limit"] == 2)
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
                                       and status("client")["streams"] == 1
                                       and status("server")["connections"] == 1)

                    async def contend():
                        # An ingress rejection can reach Linux before connect returns.
                        try:
                            pair = await a.open_connection(lab.HOST, lab.USER)
                        except ConnectionResetError:
                            return False
                        pairs.append(pair)
                        return await echo(pair, b"contender")

                    admitted = await a.gather(*(contend() for _ in range(4)))
                    assert sum(admitted) == 1, admitted
                    # One excess connection above and three losing contenders.
                    await lab.wait_for(lambda: status("server")["rejected_users"] == 4)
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


async def overlap(limit, idle=False):
    route = Route()
    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(route.accept, lab.HOST, lab.V4))
        await stack.enter_async_context(await a.start_server(lab.echo, lab.HOST, lab.TARGET))
        opts = {"sessions": 2, "pool": 2, "limit": limit, "per": 3, "version": "2"}
        if idle:
            opts.update(drain_seconds=0, drain_idle_seconds=2)
        server = lab.start("server", **opts)
        stack.push_async_callback(lab.stop, server)
        await lab.wait_for(lambda: (lab.ROOT / "server.json").exists()
                           and status("server")["state"] == "running")
        client = lab.start("client", hub=f"{lab.HOST}:{lab.V4}", **opts)
        stack.push_async_callback(lab.stop, client)
        await lab.wait_for(lambda: status("server")["current_carriers"] == 2)
        old = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(old[1].close)
        assert await echo(old, b"before")
        await lab.wait_for(lambda: status("client")["connections"] == 2)
        route.cut_control()
        if idle:
            # Stay within the first 64 KiB run across two idle intervals.
            for _ in range(24):
                await a.sleep(.2)
                assert await echo(old, b"still active")
            assert status("server")["retiring_carriers"] == 2
            await a.wait_for(lab.wait_for(lambda: all(
                status(role)["connections"] == 0 for role in ("server", "client"))), 8)
            print("paired relay survived activity and expired after silence")
            return
        await lab.wait_for(lambda: all(status(role)["current_carriers"] == 2
                                      and status(role)["retiring_carriers"] == 2
                                      for role in ("server", "client")))
        if limit == 2:
            await admission_ready("server", False)
            try:
                await a.wait_for(lab.transfer(64), 5)
            except (ConnectionError, EOFError):
                pass
            else:
                raise AssertionError("full client admitted a new stream")
            await lab.wait_for(lambda: status("server")["rejected_users"] == 1)
            assert await echo(old, b"retained")
            old[1].close()
            await lab.wait_for(lambda: status("server")["live_lanes"] == 0
                               and status("client")["connections"] == 0)
            assert status("client")["rejected_users"] == 0
            await admission_ready("server", True)
            await lab.transfer(64)
            print("full draining pair rejected at ingress and released")
            return
        new = await a.open_connection(lab.HOST, lab.USER)
        stack.callback(new[1].close)
        assert await echo(new, b"new")
        assert await echo(old, b"after")
        await lab.wait_for(lambda: status("client")["connections"] == limit
                           and status("server")["connections"] == 2)
        assert status("client")["rejected_users"] == 0
        assert status("server")["striped"] == limit - 2
        print("overlapping stripe permits", limit)


if __name__ == "__main__":
    a.run(a.wait_for(run(), 50))
    os.environ["WSSMUX_STRIPE"] = "1"
    a.run(a.wait_for(overlap(4, idle=True), 35))
    for capacity in (2, 3, 4):
        a.run(a.wait_for(overlap(capacity), 35))
