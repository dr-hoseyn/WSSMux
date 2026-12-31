"""A/B loopback test. Run from the repository root with fixtures/lab-pki prepared."""
import asyncio as a
import json
import os
import statistics
import sys
import time

import lab

clock = time.perf_counter
# Build outside the timed section. Both identity and contents differ
# across simultaneous streams and every position in each stream.
payloads = tuple(tuple(bytes((stream, seq)) + os.urandom(65534)
                       for seq in range(128)) for stream in range(4))


async def bulk(stream=0):
    r, w = await a.open_connection(lab.HOST, lab.USER)

    async def sender():
        for block in payloads[stream]:
            w.write(block)
            await w.drain()
        w.write_eof()

    async def receiver():
        for block in payloads[stream]:
            await lab.expect_echo(r, block)
        if await r.read(1):
            raise AssertionError("unexpected payload")

    try:
        await a.gather(sender(), receiver())
    finally:
        w.close()


async def run(binary, protocol, repeat):
    lab.BIN = binary
    def start(role):
        return lab.start(role, protocol=protocol, manual_tuning=False)
    server = start("server")
    client = None
    try:
        client = start("client")
        await lab.ready("startup")
        await a.sleep(1.2)
        await bulk()
        timings = []
        r, w = await a.open_connection(lab.HOST, lab.USER)
        try:
            for _ in range(1000):
                t = clock()
                w.write(b"x")
                await w.drain()
                await lab.expect_echo(r, b"x")
                timings.append(1000 * (clock() - t))
        finally:
            w.close()
        rates = []
        for _ in range(12 if os.getenv("QUALITY_BULK_ONLY") else 5):
            t = clock()
            await a.gather(*(bulk(i) for i in range(4)))
            rates.append(32 * 2**20 * 8 / (clock() - t) / 1e6)
        for _ in range(2):
            await a.gather(*(lab.transfer(4096) for _ in range(64)))
        recovered = None
        if repeat < 2 and not os.getenv("QUALITY_BULK_ONLY"):
            await lab.stop(client)
            client = None
            t = clock()
            client = start("client")
            await lab.ready("reconnect")
            recovered = clock() - t
            await lab.transfer(65536)
        print("RESULT", json.dumps(dict(binary=binary, protocol=protocol, repeat=repeat,
              mbps=statistics.median(rates), rates=rates, p50_ms=statistics.median(timings),
              p99_ms=sorted(timings)[989], restart_s=recovered, burst_ok=128)), flush=True)
    finally:
        try:
            if client is not None:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def main():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET, backlog=512):
        for protocol in (("wsmux",) if os.getenv("QUALITY_BULK_ONLY") else ("wssmux", "wsmux")):
            for i in range(int(sys.argv[1])):
                for binary in sys.argv[2:][::(-1 if i % 2 else 1)]:
                    await a.wait_for(run(binary, protocol, i), 75)


if __name__ == "__main__":
    a.run(main())
