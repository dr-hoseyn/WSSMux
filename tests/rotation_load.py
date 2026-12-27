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


async def rotation(users, cycles, idle_seconds, report):
    sessions = max(2, math.ceil((users + 256) / 512))
    opts = dict(limit=users + 256, sessions=sessions, per=512, workers=4, dial=15)
    async with await asyncio.start_server(lab.echo, lab.HOST, lab.TARGET, backlog=1024):
        server = lab.start("server", **opts)
        try:
            client = lab.start("client", pool=sessions, backend_rate=1000000, **opts)
            def sample(stage, target):
                result = {"server": resources(server), "client": resources(client)}
                for resource, snapshot in zip(result.values(), snapshots(), strict=True):
                    if "live_heap_bytes" in snapshot:
                        resource["live_heap_bytes"] = snapshot["live_heap_bytes"]
                target[stage] = result
                print(stage, json.dumps(result), flush=True)
                return result

            def snapshots():
                return status(), lab.status()

            async def ready(label):
                await lab.ready(label)
                await lab.wait_for(lambda: all(
                    s["current_carriers"] == sessions and s["carrier_slots_used"] == sessions
                    and s["connections"] == 0 for s in snapshots()))

            def check_recovered(after, baseline):
                assert status()["pid"] == server.pid and lab.status()["pid"] == client.pid, report
                for role in ("server", "client"):
                    assert after[role]["fd"] <= baseline[role]["fd"] + 8, report

            try:
                await ready("rotation baseline")
                baseline = sample("idle_before", report)
                for cycle in range(1, cycles + 1):
                    result = {"cycle": cycle}
                    report["rotations"].append(result)
                    print(f"rotation {cycle}/{cycles}", flush=True)
                    held = []

                    async def hold():
                        reader, writer = await asyncio.open_connection(lab.HOST, lab.USER)
                        held.append((reader, writer))
                        await exchange(reader, writer)

                    try:
                        async with asyncio.timeout(240):
                            for start in range(0, users, 96):
                                async with asyncio.TaskGroup() as group:
                                    for _ in range(min(96, users - start)):
                                        group.create_task(hold())
                            await lab.wait_for(lambda: all(s["connections"] == users for s in snapshots()))
                        sample("active_before", result)

                        replacement = lab.KEY.with_suffix(".next")
                        replacement.write_text(secrets.token_hex(32))
                        replacement.chmod(0o600)
                        replacement.replace(lab.KEY)
                        started = lab.NOW()
                        server.send_signal(signal.SIGHUP)
                        await lab.wait_for(lambda: status()["reload_ok"] == cycle)
                        async with asyncio.timeout(45):
                            for start in range(0, users, 512):
                                batch = held[start:start + 512]
                                await asyncio.gather(*(expect_closed(reader, 15) for reader, _ in batch))
                                for _, writer in batch:
                                    writer.close()
                        result["revoked_streams"] = len(held)
                        result["seconds_to_close"] = round(lab.NOW() - started, 3)
                    finally:
                        for _, writer in held:
                            writer.close()

                    await lab.wait_for(lambda: all(s["connections"] == 0 and
                                                   s["carrier_slots_used"] == 0 for s in snapshots()))
                    sample("revoked", result)

                    client.send_signal(signal.SIGHUP)
                    await lab.wait_for(lambda: lab.status()["reload_ok"] == cycle)
                    await ready("rotation recovery")
                    check_recovered(sample("idle_after", result), baseline)
                    for elapsed in range(0, idle_seconds, 15):
                        delay = min(15, idle_seconds - elapsed)
                        await asyncio.sleep(delay)
                        after = sample(f"idle_after_{elapsed + delay}s", result)
                        check_recovered(after, baseline)
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("users", type=int)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--cycles", type=int, choices=range(1, 4), default=1)
    parser.add_argument("--idle-seconds", type=int, choices=range(0, 76), default=0,
                        metavar="0..75")
    args = parser.parse_args()
    if not 1 <= args.users <= 25000:
        parser.error("users must be in 1..25000")
    report = {"users": args.users, "idle_seconds": args.idle_seconds, "rotations": []}
    try:
        asyncio.run(rotation(args.users, args.cycles, args.idle_seconds, report))
    finally:
        if args.report is not None:
            args.report.write_text(json.dumps(report, indent=2) + "\n")
