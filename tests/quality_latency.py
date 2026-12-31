"""Pooled TLS latency on a single live connection per run."""
import asyncio as a
import json
import statistics
import sys
import time
import lab


async def sample(binary):
    lab.BIN = binary
    server = lab.start("server", manual_tuning=False)
    client = None
    try:
        client = lab.start("client", manual_tuning=False)
        await lab.ready("latency")
        await a.sleep(1.2)
        r, w = await a.open_connection(lab.HOST, lab.USER)
        samples = []
        try:
            for i in range(5100):
                start = time.perf_counter_ns()
                w.write(b"x")
                await w.drain()
                await lab.expect_echo(r, b"x")
                if i >= 100:
                    samples.append((time.perf_counter_ns() - start) / 1e6)
        finally:
            w.close()
        return samples
    finally:
        try:
            if client is not None:
                await lab.stop(client)
        finally:
            await lab.stop(server)


async def main():
    totals = {b: [] for b in sys.argv[1:]}
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET, backlog=512):
        for i in range(4):
            for b in sys.argv[1:][::(-1 if i % 2 else 1)]:
                data = await a.wait_for(sample(b), 45)
                print("ROUND", b, i, statistics.median(data), sorted(data)[4949], flush=True)
                totals[b].extend(data)
    for b, data in totals.items():
        print("LATENCY", json.dumps(dict(binary=b, n=len(data), p50=statistics.median(data),
                                          p99=sorted(data)[19799])), flush=True)


if __name__ == "__main__":
    a.run(main())
