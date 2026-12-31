"""Measure verified concurrent downloads in an isolated network namespace."""
import asyncio as a
import hashlib
import json
import os
import sys
import time

import lab
import wan

# Detect swapped stripes even when lengths agree.
wan.PAYLOAD = hashlib.shake_256(b"WSSMux throughput").digest(512 * 1024)


async def batch(users, blocks):
    # A short warmup can fit within one tick of the Windows monotonic clock.
    start = time.perf_counter()
    latencies = await a.wait_for(
        a.gather(*(wan.download(blocks) for _ in range(users))), 360
    )
    elapsed = time.perf_counter() - start
    mbps = len(wan.PAYLOAD) * blocks * users * 8 / elapsed / 1e6
    print(json.dumps(dict(users=users, blocks=blocks, seconds=elapsed,
                          mbps=mbps, latency_ms=latencies)), flush=True)


async def snapshot_pairs(path, expected):
    # Wait outside the stopwatch for the completed batch to reach status.
    # A snapshot taken while opening a stream may predate its stripe prelude.
    # Require a publication timestamp strictly after completion, since counters
    # in one status file are sampled at different points in time.
    completed = int(time.time())
    for _ in range(100):
        state = json.loads(path.read_text())
        if (state["unix"] > completed and state["assignment_count"] == expected
                and state["streams"] == 0):
            return state["striped"]
        await a.sleep(.05)
    raise RuntimeError(f"no completed snapshot for {expected} transfers")


async def main(binary, users, blocks, rounds):
    pool = int(os.getenv("WSSMUX_POOL", "1"))
    if min(users, rounds, pool) < 1:
        raise ValueError("users, rounds and WSSMUX_POOL must be positive")
    # wan.serve reads a single byte for the block count.
    if not 1 <= blocks <= 255:
        raise ValueError("blocks must be between 1 and 255")
    lab.BIN = binary
    preset = os.getenv("WSSMUX_WAN_PROFILE")
    serial = preset == "wan9-serial"
    wan9 = serial or preset == "wan9"
    profile = wan9 or preset == "1"
    dial = 10 if profile else 3
    async with await a.start_server(wan.serve, lab.HOST, lab.TARGET):
        server = lab.start("server", hub=wan.HUB, version="2", sessions=max(4, pool),
                           lossy_wan=profile, dial=dial, manual_tuning=not wan9)
        try:
            await a.sleep(.2)
            client = lab.start("client", hub=wan.HUB, version="2", sessions=max(4, pool), pool=pool,
                               lossy_wan=profile, dial=dial, manual_tuning=not wan9)
            try:
                for _ in range(240 if profile else 120):
                    status = lab.ROOT / "server.json"
                    if status.exists() and json.loads(status.read_text())["current_carriers" if profile else "carriers"] >= pool:
                        break
                    await a.sleep(.25)
                else:
                    raise RuntimeError("no initial carrier")
                await batch(users, 1)
                await a.sleep(1.5)
                if serial:
                    previous = await snapshot_pairs(status, users)
                for index in range(rounds):
                    print("carriers", json.loads(status.read_text())["carriers"], flush=True)
                    await batch(users, blocks)
                    if serial:
                        current = await snapshot_pairs(status, (index + 2) * users)
                        if not 0 <= current - previous <= users:
                            raise RuntimeError("inconsistent stripe counters")
                        print("batch_pairs", current - previous, flush=True)
                        previous = current
                if profile:
                    # The policy is adaptive; zero pairings are a valid result.
                    await a.sleep(1.1)
                    print("paired", json.loads(status.read_text())["striped"], flush=True)
                elif os.getenv("WSSMUX_STRIPE") == "1":
                    for _ in range(50):
                        stripes = json.loads(status.read_text())["striped"]
                        if stripes >= users * (rounds + 1):
                            break
                        await a.sleep(.1)
                    print("paired", stripes, flush=True)
                    if stripes <= 0:
                        raise AssertionError("no striped transfers observed")
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)


if __name__ == "__main__":
    a.run(main(sys.argv[1], *map(int, sys.argv[2:])))
