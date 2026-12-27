"""Matched mixed-traffic benchmark. Run inside a fresh Linux network namespace."""
import asyncio
import hashlib
import json
import math
import statistics
import sys
import time

import lab
import wan

BLOCK = hashlib.shake_256(b"adaptive mixed traffic").digest(65536)
DURATION = 30


async def backend(reader, writer):
    try:
        command = await reader.readexactly(1)
        if command == b"B":
            while True:
                writer.write(BLOCK)
                await writer.drain()
        else:
            writer.write(command)
            await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass


async def trial(binary, mode, sessions):
    scheduler = mode != "baseline"
    pacing = mode in ("both", "prior", "tuned")
    server = lab.start("server", binary=binary, hub=wan.HUB, sessions=sessions, version="2",
                       load_aware=True, adaptive_scheduler=scheduler, adaptive_pacing=pacing)
    try:
        client = lab.start("client", binary=binary, hub=wan.HUB, sessions=sessions, pool=4,
                           version="2", adaptive_scheduler=scheduler, adaptive_pacing=pacing)
        try:
            status = lab.ROOT / "server.json"
            for _ in range(600):
                if status.exists() and json.loads(status.read_text())["carriers"] >= 4:
                    break
                await asyncio.sleep(.1)
            else:
                raise RuntimeError("initial carrier floor not reached")
            bins = [0] * DURATION
            latency = []
            bulk_errors = 0
            short_errors = 0
            short_successes = 0
            start = time.monotonic() + 5
            end = start + DURATION

            async def bulk():
                nonlocal bulk_errors
                while time.monotonic() < end:
                    writer = None
                    try:
                        reader, writer = await asyncio.wait_for(asyncio.open_connection(lab.HOST, lab.USER), 3)
                        writer.write(b"B")
                        await writer.drain()
                        while time.monotonic() < end:
                            remaining = end - time.monotonic()
                            if remaining <= 0:
                                break
                            try:
                                data = await asyncio.wait_for(reader.readexactly(len(BLOCK)), remaining)
                            except TimeoutError:
                                return
                            assert data == BLOCK, "corrupt bulk payload"
                            i = int(time.monotonic() - start)
                            if start <= time.monotonic() < end and 0 <= i < DURATION:
                                bins[i] += len(data)
                    except (ConnectionError, asyncio.IncompleteReadError, TimeoutError):
                        if start <= time.monotonic() < end:
                            bulk_errors += 1
                        await asyncio.sleep(.05)
                    finally:
                        if writer:
                            writer.close()
                            try:
                                await writer.wait_closed()
                            except ConnectionError:
                                pass

            async def short():
                nonlocal short_errors, short_successes
                while time.monotonic() < end:
                    t = time.monotonic()
                    writer = None
                    try:
                        reader, writer = await asyncio.wait_for(asyncio.open_connection(lab.HOST, lab.USER), 3)
                        writer.write(b"s")
                        assert await asyncio.wait_for(reader.readexactly(1), 12) == b"s"
                        if start <= t < end:
                            short_successes += 1
                            latency.append((time.monotonic() - t) * 1000)
                    except (ConnectionError, asyncio.IncompleteReadError, TimeoutError):
                        if start <= t < end:
                            short_errors += 1
                            # Include failed probes at their 12 s deadline in the latency distribution.
                            latency.append(12000)
                    finally:
                        if writer:
                            writer.close()
                            try:
                                await writer.wait_closed()
                            except ConnectionError:
                                pass
                    await asyncio.sleep(.05)

            await asyncio.wait_for(asyncio.gather(*(bulk() for _ in range(4)),
                                                  *(short() for _ in range(2))), DURATION + 25)
            rates = [n * 8 / 1e6 for n in bins]
            assert latency and short_successes, "no successful measured short probes"
            assert sum(bins), "no measured bulk payload"
            latency.sort()
            final = json.loads(status.read_text())
            peer = json.loads((lab.ROOT / "client.json").read_text())
            return dict(mbps=statistics.mean(rates), min_1s_mbps=min(rates),
                        variation=statistics.pstdev(rates) / statistics.mean(rates) if sum(rates) else None,
                        short_p99_ms=latency[math.ceil(len(latency)*.99)-1],
                        short_samples=len(latency), short_successes=short_successes, short_errors=short_errors,
                        bulk_errors=bulk_errors, rates=rates,
                        short_p50_ms=statistics.median(latency),
                        carriers=final.get("carriers", 0), carrier_slots_peak=final.get("carrier_slots_peak", 0),
                        tcp_samples=final.get("tcp_samples", 0)+peer.get("tcp_samples", 0),
                        peer_scores=final.get("peer_scores", 0),
                        adaptive_penalized=final.get("adaptive_penalized", 0),
                        pacing_waits=final.get("pacing_waits", 0)+peer.get("pacing_waits", 0),
                        loss_record_turns=final.get("loss_record_turns", 0)+peer.get("loss_record_turns", 0))
        finally:
            await lab.stop(client)
    finally:
        await lab.stop(server)


async def main():
    binary, mode, sessions = sys.argv[1:]
    async with await asyncio.start_server(backend, lab.HOST, lab.TARGET):
        print("RESULT", mode, json.dumps(await trial(binary, mode, int(sessions))), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
