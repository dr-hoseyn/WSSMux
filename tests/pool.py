"""Integration checks for the optional pre-traffic pool gate."""
import asyncio
from pathlib import Path
import subprocess
import sys

import lab


async def check(role, seconds, expected):
    cmd = [sys.executable, "-B", str(Path(__file__).resolve().parents[1] / "scripts/wait_pool.py"),
           "--binary", lab.BIN, "--config", str(lab.ROOT / (role + ".toml")),
           "--timeout", str(seconds)]
    result = await asyncio.to_thread(subprocess.run, cmd, timeout=seconds + 5)
    if result.returncode != expected:
        raise RuntimeError(f"{role}: expected {expected}, got {result.returncode}")


async def run():
    async with await asyncio.start_server(lab.echo, lab.HOST, lab.TARGET):
        server = lab.start("server", sessions=4)
        try:
            for floor in (1, 4):
                client = lab.start("client", pool=floor, sessions=4)
                try:
                    if floor == 1:
                        await lab.ready("one-carrier")
                    seconds, expected = (3, 1) if floor == 1 else (20, 0)
                    await asyncio.gather(check("server", seconds, expected),
                                         check("client", seconds, expected))
                    if floor == 4 and lab.status()["carriers"] != 4:
                        raise RuntimeError("incomplete client pool")
                    await asyncio.wait_for(lab.transfer(65536), 10)
                finally:
                    client.kill()
                    client.wait(timeout=10)
            await check("client", 2, 1)
        finally:
            server.terminate()
            server.wait(timeout=15)


if __name__ == "__main__":
    asyncio.run(run())
