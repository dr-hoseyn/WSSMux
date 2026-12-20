"""One endpoint of the two-guest release test. Run only via two_guests.py."""
import asyncio
import json
import os
import math
import statistics
from pathlib import Path
import subprocess
import sys
import time

ROLE = sys.argv[1]
MIXED = "--mixed" in sys.argv
WIDE = "--wide" in sys.argv
if MIXED:
    import mixed
CONFIG = Path("test.toml")
STATUS = Path("status.json")
DONE = b"end of test\n"


def ready():
    return subprocess.run(["./wssmux", "ready", "--config", CONFIG],
                          capture_output=True, timeout=5).returncode == 0


async def wait(proc, condition, seconds=100):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if proc.poll() is not None:
            raise RuntimeError(f"{ROLE} exited: {proc.returncode}")
        if condition():
            return
        await asyncio.sleep(.25)
    raise TimeoutError(ROLE)


async def transfer(payload):
    reader, writer = await asyncio.open_connection("127.0.0.1", 8080)
    try:
        writer.write(payload)
        await writer.drain()
        writer.write_eof()
        if await reader.readexactly(len(payload)) != payload or await reader.read(1):
            raise RuntimeError("echo mismatch")
    finally:
        writer.close()
        await writer.wait_closed()


async def batch(label):
    start = time.monotonic()
    size = 128 * 1024
    await asyncio.wait_for(asyncio.gather(*(transfer(os.urandom(size)) for _ in range(16))), 40)
    print("BATCH", label, 16 * size, round(time.monotonic() - start, 3))


async def latency_trial(pool, trial):
    # Reuse streams to measure head-of-line blocking without timing new handshakes.
    links = []
    samples = []

    async def ping(reader, writer):
        data = os.urandom(4096)
        start = time.monotonic()
        writer.write(data)
        await writer.drain()
        if await reader.readexactly(len(data)) != data:
            raise RuntimeError("echo mismatch")
        return (time.monotonic() - start) * 1000

    try:
        for _ in range(32):
            links.append(await asyncio.open_connection("127.0.0.1", 8080))
        for i in range(33):
            batch_ms = await asyncio.wait_for(asyncio.gather(*(ping(*link) for link in links)), 15)
            if i:
                samples.extend(batch_ms)
            await asyncio.sleep(.04)
        samples.sort()
        print("LOSS_RESULT", json.dumps(dict(
            trial=trial, pool=pool, samples=len(samples), median_ms=round(statistics.median(samples), 2),
            p90_ms=round(samples[math.ceil(.90 * len(samples)) - 1], 2),
            p95_ms=round(samples[math.ceil(.95 * len(samples)) - 1], 2),
            p99_ms=round(samples[math.ceil(.99 * len(samples)) - 1], 2),
            over_200_ms=sum(v > 200 for v in samples),
            mean_ms=round(statistics.mean(samples), 2),
            carriers=json.loads(STATUS.read_text())["carriers"])))
    finally:
        for _, writer in links:
            writer.close()
        await asyncio.gather(*(writer.wait_closed() for _, writer in links))


async def run(pool=None, trial=0):
    done = asyncio.Event()

    async def echo(reader, writer):
        try:
            if MIXED and pool:
                if await mixed.serve(reader, writer) == DONE:
                    done.set()
                return
            data = await reader.read(65536)
            marker = data[:len(DONE)+1]
            while data:
                writer.write(data)
                await writer.drain()
                data = await reader.read(65536)
                if data:
                    marker = (marker + data)[:len(DONE)+1]
            if marker == DONE:
                done.set()
        finally:
            writer.close()
            await writer.wait_closed()

    cfg = dict(role=ROLE, hub="192.0.2.1:8443", token_file="token",
               status_file=str(STATUS.resolve()), workers=2, sessions=8 if WIDE and pool else 4, dial=3)
    backend = None
    if ROLE == "client":
        backend = await asyncio.start_server(echo, "127.0.0.1", 9000)
        cfg.update(ca="root.der", name="test.local", allow=["127.0.0.1:9000"])
    else:
        cfg.update(cert="valid.der", key="valid-key.der", map=["127.0.0.1:8080=127.0.0.1:9000"])
    if pool or trial:
        cfg["hub"] = f"192.0.2.1:{8443 + trial}"
        if ROLE == "client" and pool:
            cfg["pool"] = pool
        STATUS.unlink(missing_ok=True)
    CONFIG.write_text("".join(f"{k} = {json.dumps(v)}\n" for k, v in cfg.items()))
    subprocess.run(["./wssmux", "check", "--config", CONFIG], check=True)
    proc = subprocess.Popen(["./wssmux", ROLE, "--config", CONFIG])
    try:
        await wait(proc, ready, 240)
        print("LINK_READY", ROLE)
        if pool:
            await wait(proc, lambda: json.loads(STATUS.read_text())["carriers"] >= pool, 60)
            if ROLE == "server":
                if MIXED:
                    result = await asyncio.wait_for(mixed.trial(("127.0.0.1", 8080)), 150)
                    print("LOSS_RESULT", json.dumps(dict(trial=trial, pool=pool, **result)))
                else:
                    await latency_trial(pool, trial)
        else:
            if ROLE == "server":
                await batch("before")
            await wait(proc, lambda: not ready() and json.loads(STATUS.read_text())["carriers"] == 0)
            print("LINK_DOWN", ROLE)
            await wait(proc, ready)
            print("LINK_RESTORED", ROLE)
            if ROLE == "server":
                await batch("after")
        if ROLE == "server":
            await asyncio.wait_for(transfer(DONE), 10)
        else:
            await asyncio.wait_for(done.wait(), 180)

        def idle():
            status = json.loads(STATUS.read_text())
            return (status["streams"] == status["connections"] == 0
                    and (pool is not None or status["reconnects"] > 0))

        await wait(proc, idle, 20)
        status = json.loads(STATUS.read_text())
        if pool and any(status[key] for key in ("reconnects", "user_rejected", "backend_failed")):
            raise RuntimeError("unexpected errors during loss test")
        print("LINK_IDLE", ROLE, "reconnects", status["reconnects"])
        if ROLE == "client":
            await asyncio.sleep(1)
    finally:
        if backend:
            backend.close()
            await backend.wait_closed()
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=20)
    if proc.returncode:
        raise RuntimeError(f"shutdown: {proc.returncode}")


async def main():
    if "--loss" in sys.argv:
        order = (4, 8, 8, 4) if WIDE else (1, 4, 4, 1)
        for trial, pool in enumerate(order):
            await run(pool, trial)
        next_trial = 4
        if "--burst" in sys.argv:
            print("RANDOM_COMPLETE")
            await asyncio.sleep(2)
            for trial, pool in enumerate(order[2:] + order[:2], start=4):
                await run(pool, trial)
            next_trial = 8
        print("LOSS_COMPLETE")
        await asyncio.sleep(2)
        await run(trial=next_trial)
    else:
        await run()


asyncio.run(main())
