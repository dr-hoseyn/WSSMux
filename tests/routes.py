"""Loopback coverage for route placement, restart and health deadlines."""
import asyncio as a
import lab


async def routes():
    primary, backup = lab.Route(), lab.Route()
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET), \
               await a.start_server(primary.accept, lab.HOST, lab.FIRST), \
               await a.start_server(backup.accept, lab.HOST, lab.SECOND):
        def start():
            return lab.start("server", sessions=2, control_silence=8, load_aware=True)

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
                await lab.stop(server)
                server = start()
                await lab.wait_for(lambda: lab.status()["reconnects"] >= 1)
                await lab.ready("new streams after server restart")
            finally:
                await lab.stop(client)
        finally:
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


if __name__ == "__main__":
    a.run(routes())
    a.run(probe())
