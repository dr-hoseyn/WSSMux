"""Exercise live reload and repeated carrier failures on isolated loopback."""
import asyncio as a
import os
import lab

PRIMARY = f"{lab.HOST}:{lab.FIRST}"
BACKUP = f"{lab.HOST}:{lab.SECOND}"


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
        async def command(name, success):
            proc = await a.create_subprocess_exec(
                lab.BIN, name, "--config", cfg, env={**os.environ, "MAINPID": str(client.pid)},
                stdout=a.subprocess.DEVNULL)
            assert (await a.wait_for(proc.wait(), 9) == 0) == success
        await command("ready", False)
        await command("systemd-reload", True)
        await command("ready", True)
        await lab.wait_for(lambda: lab.status()["policy"]["interval"] == 1)
        await a.sleep(2.2)
        refreshed = not lab.status()["health"][1]["sample"]["reachable"]
        saved = cfg.read_text()
        cfg.write_text("".join(line for line in saved.splitlines(True)
                               if not line.startswith("status_file")))
        await command("systemd-reload", False)
        cfg.write_text(saved + "\ncontrol_silence = 9\n")
        await command("systemd-reload", False)
        assert lab.status()["reload_rejected"] == 1
        await command("ready", False)
        cfg.write_text(saved)
        await command("ready", True)
        primary.cut()
        await lab.wait_for(lambda: lab.status()["peer"] is None)
        cleared = lab.status()["health"] is None
        await command("ready", False)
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
        # The same client must survive repeated control replacement.
        await a.sleep(.3)
        fds = lab.sample(client)[2]
        for count, (old, new, addr) in enumerate([
            (primary, backup, BACKUP), (backup, primary, PRIMARY),
            (primary, backup, BACKUP), (backup, primary, PRIMARY),
        ], 1):
            new.open = True
            old.cut()
            await lab.wait_for(lambda: lab.status()["peer"] == addr)
            await lab.ready(f"replacement-{count}")
            assert lab.status()["reconnects"] == count
        await lab.wait_for(lambda: not backup.links and len(primary.links) == 2)
        await a.sleep(.3)
        end_fds = lab.sample(client)[2]
        print("CLIENT_FDS", fds, end_fds)
        assert end_fds <= fds + 1
    finally:
        await lab.stop(client)


async def main():
    primary, backup = CountingRoute(), CountingRoute()
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET), \
               await a.start_server(primary.accept, lab.HOST, lab.FIRST), \
               await a.start_server(backup.accept, lab.HOST, lab.SECOND):
        server = lab.start("server", workers=1)
        try:
            await a.sleep(.25)
            await a.wait_for(verify(primary, backup), 60)
        finally:
            await lab.stop(server)


a.run(main())
