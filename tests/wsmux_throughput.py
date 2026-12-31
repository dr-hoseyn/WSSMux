"""Direct loopback WSMux speed check. Run from the repository with two binary paths."""

import argparse
import asyncio as a
import json
import os
import shutil
import sys
import tempfile
import time
from contextlib import AsyncExitStack
from pathlib import Path


async def run(lab, binary, name, loaded):
    block = os.urandom(256 * 1024)
    chunks = 128

    async def send(w):
        for _ in range(chunks):
            w.write(block)
            await w.drain()
        w.write_eof()

    async def receive(r):
        for _ in range(chunks):
            if await r.readexactly(len(block)) != block:
                raise ValueError("payload mismatch")
        if await r.read(1):
            raise ValueError("unexpected data")

    async def backend(r, w):
        try:
            tag = await r.readexactly(1)
            if tag == b"S":
                w.write(block[:2048])
                await w.drain()
            elif tag == b"D":
                await send(w)
            else:
                await receive(r)
                w.write(b"OK")
                await w.drain()
        finally:
            w.close()

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(
            await a.start_server(backend, lab.HOST, lab.TARGET)
        )
        lab.BIN = binary
        for role in ("server", "client"):
            peer = lab.start(
                role,
                protocol="wsmux",
                manual_tuning=False,
                health=role == "client",
                interval=5,
                probe_timeout=3,
            )
            stack.push_async_callback(lab.stop, peer)
            await a.sleep(0.4)
        await lab.wait_for(
            lambda: (
                lab.status().get("carriers") == 24
                if (lab.ROOT / "client.json").exists()
                else False
            )
        )

        async def transfer(tag):
            r, w = await a.open_connection(lab.HOST, lab.USER)
            try:
                w.write(tag)
                if tag == b"S":
                    w.write_eof()
                    if await r.readexactly(2048) != block[:2048] or await r.read(1):
                        raise ValueError("short response mismatch")
                elif tag == b"D":
                    w.write_eof()
                    await receive(r)
                else:
                    await send(w)
                    if await r.read() != b"OK":
                        raise ValueError("missing upload confirmation")
            finally:
                w.close()

        async def bulk(tag, start):
            async with a.TaskGroup() as group:
                for _ in range(4):
                    group.create_task(transfer(tag))
            return time.perf_counter() - start

        for tag in [b"D", b"U"]:
            start = time.perf_counter()
            stats = {}
            if loaded:
                short_ms = []
                async with a.TaskGroup() as group:
                    task = group.create_task(bulk(tag, start))
                    while not task.done():
                        await a.sleep(0.01)
                        if task.done():
                            break
                        issued = time.perf_counter()
                        await transfer(b"S")
                        short_ms.append(round((time.perf_counter() - issued) * 1000, 3))
                elapsed = task.result()
                if not short_ms:
                    raise RuntimeError("no concurrent requests")
                stats = {"streams": 4, "short_ms": short_ms}
            else:
                await transfer(tag)
                elapsed = time.perf_counter() - start
            print(
                "RESULT",
                json.dumps(
                    {
                        "build": name,
                        "direction": tag.decode(),
                        "MiB_s": round((128 if loaded else 32) / elapsed, 2),
                        **stats,
                    }
                ),
                flush=True,
            )


if __name__ == "__main__":
    root = Path.cwd()
    sys.path.insert(0, str(root / "tests"))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binaries", nargs=2, type=Path)
    parser.add_argument(
        "--loaded",
        action="store_true",
        help="Measure 2 KiB responses during four concurrent 32 MiB transfers",
    )
    args = parser.parse_args()
    original, candidate = [str(p.resolve(strict=True)) for p in args.binaries]
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        try:
            Path("fixtures/lab-pki").mkdir(parents=True)
            shutil.copyfile(
                root / "fixtures/pki/valid.der", "fixtures/lab-pki/valid.der"
            )
            import lab

            for i in [0, 1, 1, 0, 0, 1, 1, 0]:
                a.run(
                    a.wait_for(
                        run(
                            lab,
                            [original, candidate][i],
                            ["original", "candidate"][i],
                            args.loaded,
                        ),
                        60,
                    )
                )
        finally:
            os.chdir(root)
