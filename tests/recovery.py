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


async def verify(primary, backup, deadline):
    client = lab.start("client", hub=PRIMARY, backups=[BACKUP], health=True,
                       workers=1, interval=3600)
    try:
        await lab.ready("long-interval")
        await lab.wait_for(lambda: lab.status().get("health"))
        if not lab.status()["health"][1]["sample"]["reachable"]:
            raise AssertionError("backup unavailable before route failure")
        backup.cut()
        cfg = lab.ROOT / "client.toml"
        cfg.write_text(cfg.read_text().replace("interval = 3600", "interval = 1"))
        # A duplicate process must fail before it replaces the live control.
        duplicate = await a.create_subprocess_exec(lab.BIN, "client", "--config", cfg,
                                                    stderr=a.subprocess.PIPE)
        try:
            _, err = await a.wait_for(duplicate.communicate(), 3)
            if not duplicate.returncode or b"cannot lock status_file" not in err:
                raise AssertionError("duplicate client did not report status lock contention")
        finally:
            if duplicate.returncode is None:
                duplicate.kill()
                await duplicate.wait()
        async def command(name, success):
            proc = await a.create_subprocess_exec(
                lab.BIN, name, "--config", cfg, env={**os.environ, "MAINPID": str(client.pid)},
                stdout=a.subprocess.DEVNULL)
            try:
                code = await a.wait_for(proc.wait(), 9)
                if (code == 0) != success:
                    raise AssertionError(f"unexpected {name} exit code: {code}")
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
        await command("ready", False)
        await command("systemd-reload", True)
        first = lab.status()["reload_ack"]
        await command("systemd-reload", True)
        second = lab.status()["reload_ack"]
        if not second["accepted"] or first["id"] == second["id"]:
            raise AssertionError("stale reload acknowledgment")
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
        if lab.status()["reload_rejected"] != 1:
            raise AssertionError("expected one rejected reload")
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
        if len(primary.links) != 1:
            raise AssertionError("expected only the primary control link")
        backup.open = True
        await lab.wait_for(lambda: len(backup.links) >= 1)
        await lab.ready("after-refusals")
        state = lab.status()
        if state["peer"] != PRIMARY or state["reconnects"] != 0:
            raise AssertionError("refusals disturbed the primary control link")
        print("RELIABILITY", dict(refreshed=refreshed, cleared=cleared,
                                  attempts=attempts), flush=True)
        if not (refreshed and cleared and 1 <= attempts <= 7):
            raise AssertionError("unexpected health state or retry count")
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
            if lab.status()["reconnects"] != count:
                raise AssertionError(f"expected {count} control reconnects")
        # Recovery must still finish within the normal readiness deadline.
        # The pool is a floor: a replacement and a recovered carrier can both
        # be healthy. The server retires surplus idle carriers after 60 s.
        def settled():
            state = lab.status()
            return (not backup.links and state["peer"] == PRIMARY
                    and state["current_carriers"] >= 1
                    and len(primary.links) == state["current_carriers"] + 1
                    and not state["recovering_carriers"] and not state["retiring_carriers"]
                    and not state["streams"])

        await lab.wait_for(settled)
        if len(primary.links) > 2:
            print("WAIT_IDLE_CARRIERS", len(primary.links) - 1, flush=True)
            deadline.reschedule(deadline.when() + 70)
            async with a.timeout(70):
                while len(primary.links) != 2 or not settled():
                    await a.sleep(.25)
        if lab.status()["reconnects"] != count:
            raise AssertionError("control link changed during idle retirement")
        await a.sleep(.3)
        end_fds = lab.sample(client)[2]
        print("CLIENT_FDS", fds, end_fds)
        if end_fds > fds + 1:
            raise AssertionError(f"open descriptors increased from {fds} to {end_fds}")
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
            async with a.timeout(60) as deadline:
                await verify(primary, backup, deadline)
        finally:
            await lab.stop(server)


a.run(main())
