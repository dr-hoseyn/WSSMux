"""Verify that stalled system DNS leaves the live client responsive on Linux."""
import asyncio
import os
from pathlib import Path
import subprocess
import tempfile

import lab
from generations import status


async def run(directory):
    library = directory / "slow-dns.so"
    started = directory / "lookups"
    subprocess.run(["cc", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC",
                    "tests/slow_dns.c", "-o", library, "-ldl"], check=True)
    target = f"slow-backend.invalid:{lab.TARGET}"
    server = lab.start("server", target=target, shutdown_drain_seconds=0)
    client = None
    connections = []
    try:
        client = lab.start("client", target=target, dial=3, shutdown_drain_seconds=0,
                           process_env={**os.environ, "LD_PRELOAD": str(library),
                                        "WSSMUX_DNS_STARTED": str(started)})
        await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                           and status("client")["current_carriers"] > 0)
        for _ in range(24):
            _, writer = await asyncio.open_connection(lab.HOST, lab.USER)
            connections.append(writer)
            writer.write(b"slow backend")
            await writer.drain()
        await asyncio.wait_for(lab.wait_for(
            lambda: started.exists() and started.stat().st_size >= 16), 5)
        stamp = status("client")["unix"]
        await asyncio.wait_for(lab.wait_for(
            lambda: status("client")["unix"] > stamp
            and status("client")["backend_dns_timeouts"] >= len(connections)), 8)

        # All 16 system calls are still stalled, including after dial timeout.
        # Fresh traffic must not create additional resolver threads.
        _, writer = await asyncio.open_connection(lab.HOST, lab.USER)
        connections.append(writer)
        writer.write(b"another lookup")
        await writer.drain()
        await asyncio.wait_for(lab.wait_for(
            lambda: status("client")["backend_dns_timeouts"] >= len(connections)), 8)
        lookups = started.stat().st_size
        print("PASS fresh status during stalled DNS", flush=True)

        client.terminate()
        assert await asyncio.to_thread(client.wait, 5) == 0
        assert status("client")["state"] == "stopped"
        print("PASS client exited and published stopped status while DNS remained stalled",
              flush=True)
        assert lookups == 16, lookups
        print("PASS timed-out requests did not increase system resolver concurrency")
    finally:
        for writer in connections:
            writer.close()
        if client is not None and client.poll() is None:
            client.kill()
            client.wait(timeout=5)
        await lab.stop(server)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        asyncio.run(run(Path(directory)))
