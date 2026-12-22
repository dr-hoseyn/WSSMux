"""Threshold, ordered tails, fallback and half-close on a real TLS loopback."""
import asyncio as a
import json
import os

import lab


async def exercise(pool, capable, limit=32):
    os.environ["WSSMUX_STRIPE"] = "1"
    server = lab.start("server", version="2", sessions=pool, limit=limit,
                       bulk_download=True, load_aware=True)
    try:
        await a.sleep(.3)
        os.environ["WSSMUX_STRIPE"] = str(int(capable))
        client = lab.start("client", version="2", sessions=pool, pool=pool, limit=limit)
        try:
            path = lab.ROOT / "server.json"

            def status():
                try:
                    return json.loads(path.read_text())
                except (PermissionError, FileNotFoundError):
                    return dict(carriers=-1, striped=-1, duplex=-1, connections=-1, received=-1)

            await lab.wait_for(lambda: path.exists() and status()["carriers"] == pool)
            expected = 0
            received = 0
            for n in (1, 524287, 524288, 524289, 1048575, 1048576,
                      1048577, 1114112, 1114113, 1179648, 4194305):
                await a.wait_for(lab.transfer(n), 12)
                if n > 1048576 and capable and pool >= 3 and limit > 2:
                    expected += 1
                received += n
                await lab.wait_for(lambda: status()["connections"] == 0
                                   and status()["received"] >= received)
                snapshot = status()
                assert snapshot["duplex"] == 0
                assert 0 <= snapshot["striped"] <= expected
            if expected:
                assert snapshot["striped"] > 0
            if limit > 2:
                await a.wait_for(a.gather(*(lab.transfer(2097152+i) for i in range(5))), 20)
            print("ok", pool, capable, limit, expected, flush=True)
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


async def main():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
        await exercise(8, True)
        await exercise(2, True)
        await exercise(4, False)
        await exercise(4, True, 2)


if __name__ == "__main__":
    a.run(main())
