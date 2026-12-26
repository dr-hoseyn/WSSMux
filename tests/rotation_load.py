"""Verify token revocation under concurrent WSS load on an isolated Linux host."""
import argparse
import asyncio
import json
import math
import secrets
import signal
from pathlib import Path

import lab
from admission_reload import exchange, expect_closed, status


def resources(process):
    proc = Path("/proc") / str(process.pid)
    rss = next(line for line in (proc / "status").read_text().splitlines()
               if line.startswith("VmRSS:"))
    return {"pid": process.pid, "fd": len(list((proc / "fd").iterdir())),
            "rss_kib": int(rss.split()[1])}


async def rotation(users, report):
    sessions = max(2, math.ceil((users + 256) / 512))
    opts = dict(limit=users + 256, sessions=sessions, per=512, workers=4, dial=15)
    async with await asyncio.start_server(lab.echo, lab.HOST, lab.TARGET, backlog=1024):
        server = lab.start("server", **opts)
        try:
            client = lab.start("client", pool=sessions, backend_rate=1000000, **opts)
            held = []

            def sample(stage):
                result = {"server": resources(server), "client": resources(client)}
                report[stage] = result
                print(stage, json.dumps(result), flush=True)
                return result

            def snapshots():
                return status(), lab.status()

            async def ready(label):
                await lab.ready(label)
                await lab.wait_for(lambda: all(
                    s["current_carriers"] == sessions and s["carrier_slots_used"] == sessions
                    and s["connections"] == 0 for s in snapshots()))

            async def hold():
                reader, writer = await asyncio.open_connection(lab.HOST, lab.USER)
                held.append((reader, writer))
                await exchange(reader, writer)

            try:
                await ready("rotation baseline")
                baseline = sample("idle_before")
                async with asyncio.timeout(240):
                    for start in range(0, users, 96):
                        await asyncio.gather(*(hold() for _ in range(min(96, users - start))))
                    await lab.wait_for(lambda: all(s["connections"] == users for s in snapshots()))
                sample("active_before")

                replacement = lab.KEY.with_suffix(".next")
                replacement.write_text(secrets.token_hex(32))
                replacement.chmod(0o600)
                replacement.replace(lab.KEY)
                started = lab.NOW()
                server.send_signal(signal.SIGHUP)
                await lab.wait_for(lambda: status()["reload_ok"] == 1)
                async with asyncio.timeout(45):
                    for start in range(0, users, 512):
                        batch = held[start:start + 512]
                        await asyncio.gather(*(expect_closed(reader, 15) for reader, _ in batch))
                        for _, writer in batch:
                            writer.close()
                report["revoked_streams"] = len(held)
                report["seconds_to_close"] = round(lab.NOW() - started, 3)
                await lab.wait_for(lambda: all(s["connections"] == 0 and
                                               s["carrier_slots_used"] == 0 for s in snapshots()))
                sample("revoked")

                client.send_signal(signal.SIGHUP)
                await lab.wait_for(lambda: lab.status()["reload_ok"] == 1)
                await ready("rotation recovery")
                after = sample("idle_after")
                assert status()["pid"] == server.pid and lab.status()["pid"] == client.pid
                for role in ("server", "client"):
                    assert after[role]["fd"] <= baseline[role]["fd"] + 8, report
            finally:
                for _, writer in held:
                    writer.close()
                await lab.stop(client)
        finally:
            await lab.stop(server)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("users", type=int)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    if not 1 <= args.users <= 25000:
        parser.error("users must be in 1..25000")
    report = {"users": args.users}
    try:
        asyncio.run(rotation(args.users, report))
    finally:
        if args.report is not None:
            args.report.write_text(json.dumps(report, indent=2) + "\n")
