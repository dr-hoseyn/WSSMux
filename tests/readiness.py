"""Exercise the readiness CLI with a real tunnel and an abrupt client exit."""
import asyncio
import subprocess

import lab


def succeeds(role, command="ready"):
    result = subprocess.run(
        [lab.BIN, command, "--config", lab.ROOT / (role + ".toml")],
        capture_output=True, timeout=5,
    )
    return result.returncode == 0


async def run():
    async with await asyncio.start_server(lab.echo, lab.HOST, lab.TARGET) as backend:
        server = lab.start("server")
        try:
            await lab.wait_for(lambda: succeeds("server", "status"))
            assert not succeeds("server")
            client = lab.start("client")
            try:
                await lab.wait_for(lambda: succeeds("client") and succeeds("server"))
                await asyncio.wait_for(lab.transfer(256 * 1024), 10)
                await lab.wait_for(lambda: lab.status()["backend_connected"] == 1)
                backend.close()
                await backend.wait_closed()
                reader, writer = await asyncio.open_connection(lab.HOST, lab.USER)
                try:
                    writer.write(b"test")
                    await writer.drain()
                    assert not await asyncio.wait_for(reader.read(1), 10)
                except ConnectionError:
                    pass
                finally:
                    writer.close()
                await lab.wait_for(lambda: lab.status()["backend_failed"] == 1)
                assert succeeds("client")
                async with await asyncio.start_server(lab.echo, lab.HOST, lab.TARGET):
                    await asyncio.wait_for(lab.transfer(), 10)
                    await lab.wait_for(lambda: lab.status()["backend_connected"] == 2)
                client.kill()
                client.wait(timeout=5)
                assert succeeds("client", "status")
                assert not succeeds("client")
                await lab.wait_for(lambda: not succeeds("server"))
                assert server.poll() is None and succeeds("server", "status")
            finally:
                if client.poll() is None:
                    client.kill()
                    client.wait(timeout=5)
        finally:
            server.terminate()
            server.wait(timeout=15)


if __name__ == "__main__":
    asyncio.run(run())
