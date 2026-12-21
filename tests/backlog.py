"""Linux loopback diagnostic. Hold asyncio accept batch size fixed across listen depths."""

import asyncio as a
import json
import socket
from pathlib import Path
from collections import Counter
import lab


def drops():
    lines = Path("/proc/net/netstat").read_text().splitlines()
    for i, line in enumerate(lines):
        if line.startswith("TcpExt:"):
            values = dict(zip(line.split()[1:], map(int, lines[i + 1].split()[1:])))
            return values["ListenOverflows"], values["ListenDrops"]


def depth():
    for row in Path("/proc/net/tcp").read_text().splitlines()[1:]:
        f = row.split()
        if f[3] == "0A" and int(f[1].split(":")[1], 16) == lab.TARGET:
            return int(f[4].split(":")[1], 16)
    return 0


async def trial(backlog):
    # Keep asyncio's callbacks and accept batch size constant across runs.
    async with await a.start_server(
        lab.echo, lab.HOST, lab.TARGET, backlog=100
    ) as echo:
        with socket.fromfd(
            echo.sockets[0].fileno(), socket.AF_INET, socket.SOCK_STREAM
        ) as listener:
            listener.listen(backlog)
        server = lab.start("server")
        try:
            client = lab.start("client")
            try:
                await lab.ready("backlog warmup")
                initial = drops()
                peak = 0

                async def sample():
                    nonlocal peak
                    while True:
                        peak = max(peak, depth())
                        await a.sleep(0.05)

                async def transfer():
                    try:
                        await a.wait_for(lab.transfer(8192), 8)
                        return "ok"
                    except (TimeoutError, ConnectionError, EOFError, OSError) as exc:
                        return type(exc).__name__

                sampler = a.create_task(sample())
                try:
                    for n in [64, 256, 512, 1024, 1024, 1024]:
                        outcomes = Counter(
                            await a.gather(*(transfer() for _ in range(n)))
                        )
                        print(
                            "BATCH",
                            backlog,
                            n,
                            outcomes,
                            "maximum_backend_queue",
                            peak,
                            "overflow/drop deltas",
                            tuple(y - x for x, y in zip(initial, drops())),
                            flush=True,
                        )
                        await a.sleep(0.5)
                    await a.sleep(2)
                    for role in ["server", "client"]:
                        status = json.loads((lab.ROOT / (role + ".json")).read_text())
                        keys = (
                            "fd_accept_errors",
                            "queue_full",
                            "rejected_users",
                            "data_timeout",
                            "backend_failures",
                            "backend_timeouts",
                            "backend_refused",
                            "relay_failures",
                            "reconnects",
                        )
                        print(
                            "OUTCOMES",
                            role,
                            backlog,
                            {k: status.get(k) for k in keys},
                            flush=True,
                        )
                finally:
                    sampler.cancel()
                    await a.gather(sampler, return_exceptions=True)
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def run():
    for n in [100, 4096]:
        await trial(n)


if __name__ == "__main__":
    a.run(run())
