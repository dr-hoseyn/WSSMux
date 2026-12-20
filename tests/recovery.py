"""Exercise live reload and repeated carrier failures on isolated loopback."""
import asyncio as a
import signal
import lab

PRIMARY = "127.0.0.1:33186"
BACKUP = "127.0.0.1:33187"


class CountingRoute(lab.Route):
    def __init__(self):
        super().__init__()
        self.refused = 0

    async def accept(self, reader, writer):
        if not self.open:
            self.refused += 1
        await super().accept(reader, writer)


async def verify(primary, backup):
    client = lab.start("client", hub=PRIMARY, backups=[BACKUP], health=True,
                       workers=1, interval=3600)
    try:
        await lab.ready("long-interval")
        await lab.wait_for(lambda: lab.status().get("health"))
        assert lab.status()["health"][1]["sample"]["reachable"]
        backup.cut()
        cfg = lab.ROOT / "client.toml"
        cfg.write_text(cfg.read_text().replace("interval = 3600", "interval = 1"))
        # A duplicate process must fail before it replaces the live control.
        duplicate = await a.create_subprocess_exec(lab.BIN, "client", "--config", cfg,
                                                    stderr=a.subprocess.PIPE)
        try:
            _, err = await a.wait_for(duplicate.communicate(), 3)
            assert duplicate.returncode and b"cannot lock status_file" in err
        finally:
            if duplicate.returncode is None:
                duplicate.kill()
                await duplicate.wait()
        client.send_signal(signal.SIGHUP)
        await lab.wait_for(lambda: lab.status()["policy"]["interval"] == 1)
        await a.sleep(2.2)
        refreshed = not lab.status()["health"][1]["sample"]["reachable"]
        primary.cut()
        await lab.wait_for(lambda: lab.status()["peer"] is None)
        cleared = lab.status()["health"] is None
        backup.open = True
        await lab.wait_for(lambda: lab.status()["peer"] == BACKUP)
        await lab.ready("after-reload-disconnect")
        await lab.wait_for(lambda: lab.status()["health"] and
                           lab.status()["health"][1]["sample"]["reachable"])
    finally:
        await lab.stop(client)

    primary.open = True
    backup.open = False
    await lab.wait_for(lambda: not primary.links and not backup.links)
    client = lab.start("client", hub=PRIMARY, backups=[BACKUP], workers=1)
    try:
        await lab.ready("before-refusals")
        await lab.wait_for(lambda: len(primary.links) >= 2)
        primary.open = False
        primary.refused = 0
        for link in primary.links[1:]:
            link.close()
        await a.sleep(4.2)
        attempts = primary.refused
        assert len(primary.links) == 1
        backup.open = True
        await lab.wait_for(lambda: len(backup.links) >= 1)
        await lab.ready("after-refusals")
        assert lab.status()["peer"] == PRIMARY
        assert lab.status()["reconnects"] == 0
        print("RELIABILITY", dict(refreshed=refreshed, cleared=cleared,
                                  attempts=attempts), flush=True)
        assert refreshed and cleared and 1 <= attempts <= 7
    finally:
        await lab.stop(client)


async def main():
    primary, backup = CountingRoute(), CountingRoute()
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET), \
               await a.start_server(primary.accept, lab.HOST, 33186), \
               await a.start_server(backup.accept, lab.HOST, 33187):
        server = lab.start("server", workers=1)
        try:
            await a.sleep(.25)
            await a.wait_for(verify(primary, backup), 60)
        finally:
            await lab.stop(server)


a.run(main())
