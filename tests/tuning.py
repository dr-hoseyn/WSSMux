"""Run after fixtures/generate.sh with WSSMUX_BIN set to the candidate."""
import asyncio
import json
import os
import subprocess
import tempfile
from pathlib import Path

import lab


async def exercise():
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        processes = []
        held = []

        def start(role, single_cpu=False, **extra):
            cfg = dict(role=role, hub=f"{lab.HOST}:{lab.HUB}", token_file=str(lab.KEY),
                       status_file=str(root / f"{role}.json"), **extra)
            if role == "server":
                cfg.update(cert=str(lab.ROOT / "valid.der"), key=str(lab.ROOT / "valid-key.der"),
                           map=[f"{lab.HOST}:{lab.USER}={lab.TARGET_ADDR}"])
            else:
                cfg.update(ca=str(lab.ROOT / "root.der"), name="test.local", allow=[lab.TARGET_ADDR])
            path = root / f"{role}.toml"
            path.write_text("\n".join(f"{key} = {json.dumps(value)}" for key, value in cfg.items()))
            cmd = [lab.BIN, role, "--config", path]
            if single_cpu:
                cmd = ["taskset", "-c", str(min(os.sched_getaffinity(0))), *cmd]
            process = subprocess.Popen(cmd)
            processes.append(process)
            return process

        async def snapshot(role, check):
            path = root / f"{role}.json"
            async with asyncio.timeout(12):
                while True:
                    if path.exists():
                        value = json.loads(path.read_text())
                        if check(value):
                            return value
                    await asyncio.sleep(.05)

        async def connect():
            reader, writer = await asyncio.open_connection(lab.HOST, lab.USER)
            held.append(writer)
            writer.write(b"ok")
            assert await reader.readexactly(2) == b"ok"

        async with await asyncio.start_server(lab.echo, lab.HOST, lab.TARGET):
            try:
                start("server")
                await snapshot("server", lambda s: s["state"] == "running")
                client = start("client", manual_tuning=True, limit=8, sessions=1, workers=1, max_workers=2)
                live = await snapshot("client", lambda s: s["carriers"] == 1)
                assert (live["workers"], live["max_workers"], live["draining_workers"]) == (1, 2, 0)
                server = await snapshot("server", lambda s: s["carriers"] == 1)
                for state in (live, server):
                    algorithms = state["carrier_congestion"]
                    assert sum(algorithms.values()) == state["carriers"]
                    if os.path.exists("/proc/sys/net/ipv4/tcp_congestion_control"):
                        assert "unknown" not in algorithms
                assert 1 <= server["base_workers"] <= 4
                assert server["base_workers"] == server["workers"] <= server["max_workers"] <= 6
                assert not server["draining_workers"]
                assert server["assignment_limit"] == 8
                assert server["receive_total_auto"] and server["receive_total"] == 512 << 20
                assert server["queue_limit"] == min(2048, server["effective_limit"])
                assert server["agreed_sessions"] == 1 and server["agreed_limit"] == 8
                await asyncio.gather(*(connect() for _ in range(8)))
                try:
                    await connect()
                except (ConnectionError, EOFError):
                    pass
                else:
                    raise AssertionError("peer capacity exceeded")
                await snapshot("server", lambda s: s["rejected_users"] == 1)
                for writer in held:
                    writer.close()
                await snapshot("server", lambda s: s["connections"] == 0)
                await lab.transfer()
                client.kill()
                client.wait(5)
                await snapshot("server", lambda s: s["agreed_limit"] is None)
                pinned = hasattr(os, "sched_getaffinity")
                client = start("client", single_cpu=pinned, workers="auto", resume_record_bytes=16384, resume_read_timeout=10)
                await snapshot("server", lambda s: (s["agreed_limit"] or 0) > 8 and s["carriers"])
                auto = await snapshot("client", lambda s: s["pid"] == client.pid and s["carriers"] > 0)
                await snapshot("client", lambda s: s["carriers"] == 24 and s["agreed_sessions"] == 26)
                if pinned:
                    assert (auto["base_workers"], auto["max_workers"]) == (1, 1)
                await lab.transfer(512 * 1024)
            finally:
                for writer in held:
                    writer.close()
                for proc in reversed(processes):
                    if proc.poll() is None:
                        proc.kill()
                    proc.wait(5)


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(exercise(), 50))
