"""Linux only. Pass a writable cgroup v2 parent in WSSMUX_TEST_CGROUP."""
import asyncio as a
import errno
import os
from pathlib import Path
import tempfile

import lab
from descriptors import snapshot


async def exercise(group, server):
    await lab.ready("initial")
    reader, writer = await a.open_connection(lab.HOST, lab.USER)
    try:
        writer.write(b"a")
        assert await reader.readexactly(1) == b"a"
        (group / "cgroup.procs").write_text(str(server.pid))
        # Only charge new allocations of our disposable server. Leave the
        # already established carriers and stream in their original cgroup.
        current = int((group / "memory.current").read_text())
        (group / "memory.max").write_text(str(current + 3 * 1024**2))
        await a.sleep(1.5)
        success = 0
        for _ in range(20):
            try:
                await a.wait_for(lab.transfer(64), 3)
                success += 1
            except (ConnectionError, a.IncompleteReadError):
                pass
            except OSError as exc:
                # The reset can arrive before asyncio writes the FIN.
                if exc.errno != errno.ENOTCONN:
                    raise
        writer.write(b"b")
        assert await reader.readexactly(1) == b"b"
        print("new transfers under pressure", success, "of 20, existing survived", flush=True)
        if not os.getenv("WSSMUX_TEST_BASELINE"):
            assert success == 0
            status = await snapshot("server", lambda v: v["memory_rejected"] >= 20)
            assert status["memory_pressure"] and status["resource_remaining"] == 0
            assert status["memory_available_bytes"] < status["memory_recovery_bytes"]
    finally:
        (group / "memory.max").write_text("max")
        writer.close()
    await lab.ready("memory released")
    assert "oom_kill 0" in (group / "memory.events").read_text()


async def main():
    parent = Path(os.environ["WSSMUX_TEST_CGROUP"])
    group = Path(tempfile.mkdtemp(dir=parent, prefix="wssmux-test-"))
    try:
        async with await a.start_server(lab.echo, lab.HOST, lab.TARGET):
            server = lab.start("server")
            try:
                client = lab.start("client")
                try:
                    await a.wait_for(exercise(group, server), 90)
                finally:
                    await lab.stop(client)
            finally:
                await lab.stop(server)
    finally:
        group.rmdir()


if __name__ == "__main__":
    a.run(main())
