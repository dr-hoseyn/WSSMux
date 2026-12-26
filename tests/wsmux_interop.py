"""WSMux IPv6, remote transport and token migration over real TCP sockets."""

import asyncio
import json
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path


def config(root, label, role, hub, token, remote=False, **settings):
    path = root / f"{label}-{role}.toml"
    opts = {
        "role": role,
        "protocol": "wsmux",
        "hub": hub,
        "token_file": str(token),
        "workers": 1,
        "dial": 3,
    }
    if remote:
        opts["allow_plaintext_remote"] = True
    if role == "server":
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        opts["map"] = [f"127.0.0.1:{port}=127.0.0.1:9"]
        opts["status_file"] = str(path.with_suffix(".json"))
    else:
        opts["allow"] = ["127.0.0.1:9"]
    opts.update(settings)
    path.write_text("".join(f"{key} = {json.dumps(value)}\n" for key, value in opts.items()))
    return path


def command(binary, role, cfg, prefix=(), error=None):
    proc = subprocess.run(
        [*prefix, binary, role, "--config", cfg],
        capture_output=True,
        text=True,
        timeout=10,
    )
    if error:
        assert proc.returncode and error in proc.stderr, (proc.stdout, proc.stderr)
    else:
        assert proc.returncode == 0 and "16384 bytes" in proc.stdout, (proc.stdout, proc.stderr)


@contextmanager
def server(binary, cfg):
    status = cfg.with_suffix(".json")
    status.unlink(missing_ok=True)
    with subprocess.Popen([binary, "server", "--config", cfg]) as proc:
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                assert proc.poll() is None, proc.returncode
                if status.exists() and json.loads(status.read_text())["state"] == "running":
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError(f"server did not start: {cfg.name}")
            yield
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    raise


def free_port(addr, family=socket.AF_INET):
    with socket.socket(family) as sock:
        sock.bind((addr, 0))
        return sock.getsockname()[1]


async def ipv6(root, current, token):
    port = free_port("::1", socket.AF_INET6)
    origin = config(root, "ipv6", "server", f"[::1]:{port}", token)
    requests = []

    async def copy(reader, writer):
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
        writer.write_eof()

    async def relay(reader, writer):
        upstream, outbound = await asyncio.open_connection("::1", port)
        try:
            for _ in range(2):
                header = await reader.readuntil(b"\r\n\r\n")
                requests.append(header)
                outbound.write(header)
                await outbound.drain()
                writer.write(await upstream.readuntil(b"\r\n\r\n"))
                await writer.drain()
            await asyncio.gather(copy(reader, outbound), copy(upstream, writer))
        finally:
            writer.close()
            outbound.close()

    with server(current, origin):
        async with await asyncio.start_server(relay, "::1", 0) as proxy:
            proxy_port = proxy.sockets[0].getsockname()[1]
            backup = f"[::1]:{proxy_port}"
            unavailable = f"127.0.0.1:{free_port('127.0.0.1')}"
            for label, hub, authority, settings in (
                ("ipv6", backup, backup, {}),
                ("backup", unavailable, backup, {"backups": [backup]}),
                ("named", backup, f"tunnel.test:{proxy_port}", {"name": "tunnel.test"}),
            ):
                requests.clear()
                client = config(root, label, "client", hub, token, **settings)
                await asyncio.to_thread(command, current, "probe", client)
                assert len(requests) == 2, (label, len(requests))
                assert requests[0].startswith(b"OPTIONS * HTTP/1.1\r\n")
                assert requests[1].startswith(b"GET /probe HTTP/1.1\r\n")
                assert all(f"\r\nHost: {authority}\r\n".encode() in head for head in requests), label
    print("IPv6, backup and named routes sent the expected HTTP authority and passed the probe")


def remote(root, current, token, client_ns):
    addr = "192.0.2.1"
    hub = f"{addr}:{free_port(addr)}"
    prefix = ("ip", "netns", "exec", client_ns)
    denied = "non-loopback wsmux hubs require allow_plaintext_remote = true"
    command(current, "server", config(root, "remote-denied", "server", hub, token), error=denied)
    with server(current, config(root, "remote", "server", hub, token, remote=True)):
        command(current, "probe", config(root, "remote-denied", "client", hub, token), prefix,
                error=denied)
        command(current, "probe", config(root, "remote", "client", hub, token, remote=True), prefix)
    print("Remote WSMux refused without opt-in and passed across veth with opt-in")


def migration(root, current, previous, token):
    hub = f"127.0.0.1:{free_port('127.0.0.1')}"
    short = root / "short-token"
    short.write_text(secrets.token_hex(8))
    short.chmod(0o600)
    old_server = config(root, "short", "server", hub, short)
    old_client = config(root, "short", "client", hub, short)
    error = "wsmux requires a 64-digit hexadecimal token"
    command(current, "server", old_server, error=error)
    with server(previous, old_server):
        command(previous, "probe", old_client)
        command(current, "probe", old_client, error=error)

    rotated_server = config(root, "rotated", "server", hub, token)
    rotated_client = config(root, "rotated", "client", hub, token)
    with server(previous, rotated_server):
        command(current, "probe", rotated_client)
    with server(current, rotated_server):
        command(previous, "probe", rotated_client)
    print("Short tokens rejected after upgrade and both mixed pairs passed after rotation")


if __name__ == "__main__":
    current, previous = (Path(arg).resolve() for arg in sys.argv[1:3])
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        token = root / "token"
        token.write_text(secrets.token_hex(32))
        token.chmod(0o600)
        asyncio.run(ipv6(root, current, token))
        remote(root, current, token, sys.argv[3])
        migration(root, current, previous, token)
