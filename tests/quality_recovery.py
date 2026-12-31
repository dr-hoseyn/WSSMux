"""Verify forwarding through a delayed local link and a short interruption."""
import asyncio as a
import json
import os
import sys
import time

import lab


async def check(binary):
    lab.BIN = binary
    protocol = os.getenv("QUALITY_PROTOCOL", "wssmux")
    route = lab.Route()
    route.propagation = 0.020
    target = f"localhost:{lab.TARGET}"
    async with await a.start_server(route.accept, lab.HOST, lab.FIRST, backlog=256):
        server = lab.start("server", protocol=protocol, target=target, manual_tuning=False)
        client = None
        try:
            client = lab.start("client", protocol=protocol, hub=f"{lab.HOST}:{lab.FIRST}", target=target,
                               metrics_bind=f"{lab.HOST}:{lab.SECOND}", manual_tuning=False)
            await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                               and lab.status()["current_carriers"] >= 4)
            await lab.ready("relay")
            for _ in range(16):
                await a.gather(*(lab.transfer(2048) for _ in range(64)))
            r, w = await a.open_connection(lab.HOST, lab.USER)
            try:
                for n in (64, 1024 * 1024):
                    payload = os.urandom(n)
                    w.write(payload)
                    await w.drain()
                    await lab.expect_echo(r, payload)
                start = time.perf_counter()
                route.cut()
                await a.sleep(.25)
                route.open = True

                async def admission():
                    await lab.ready("new admission after outage")
                    return time.perf_counter() - start

                async with a.TaskGroup() as group:
                    probe = group.create_task(admission())
                    payload = os.urandom(256 * 1024)
                    w.write(payload)
                    await w.drain()
                    await a.wait_for(lab.expect_echo(r, payload), 15)
                    recovery = time.perf_counter() - start
                    w.write_eof()
                    if await r.read(1):
                        raise AssertionError("duplicate data")
                new_user = probe.result()
            finally:
                w.close()
            await lab.transfer(65536)
            reader, writer = await a.open_connection(lab.HOST, lab.SECOND)
            writer.write(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            await writer.drain()
            text = (await reader.read()).decode()
            writer.close()
            stages = [stage for stage in ("queue", "pacing", "dns", "connect")
                      if f"wssmux_backend_{stage}_timeouts_total" in text]
            if binary == sys.argv[-1] and len(stages) != 4:
                raise AssertionError("missing backend counters")
            print("RECOVERED", json.dumps(dict(binary=binary, protocol=protocol, connections=1024,
                    interruption_s=.25, round_trip_delay_ms=40, echo_after_cut_s=recovery,
                    new_admission_s=new_user, timeout_metrics=stages)), flush=True)
        finally:
            # Close the delay proxy first, while the endpoints can still
            # answer pending reads, before terminating the Windows processes.
            try:
                route.cut()
                await a.wait_for(lab.wait_for(lambda: not route.links), 5)
            finally:
                await a.gather(*(lab.stop(p) for p in (client, server) if p is not None))


async def main():
    async with await a.start_server(lab.echo, lab.HOST, lab.TARGET, backlog=512):
        for binary in sys.argv[1:]:
            await a.wait_for(check(binary), 90)


if __name__ == "__main__":
    a.run(main())
