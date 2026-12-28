"""Two-process WSMux loopback checks. Set WSSMUX_BIN to a built binary."""

import concurrent.futures
import http.client
import json
import os
import secrets
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

BIN = str(Path(os.getenv("WSSMUX_BIN", "target/debug/wssmux")).resolve())


def scrape(port, method="GET", path="/metrics", expected=200):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        conn.request(method, path)
        response = conn.getresponse()
        assert response.status == expected
        assert response.getheader("Content-Type").startswith("text/plain; version=0.0.4")
        return response.read().decode()
    finally:
        conn.close()


def scrape_after_fd_pressure(port, process):
    import resource

    limit = resource.prlimit(process.pid, resource.RLIMIT_NOFILE)
    resource.prlimit(process.pid, resource.RLIMIT_NOFILE, (3, limit[1]))
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
            sock.sendall(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            time.sleep(0.35)
            assert process.poll() is None, "metrics accept stopped the WSMux client"
            resource.prlimit(process.pid, resource.RLIMIT_NOFILE, limit)
            response = http.client.HTTPResponse(sock)
            with response:
                response.begin()
                assert response.status == 200
                assert b"wssmux_connections" in response.read()
    finally:
        if process.poll() is None:
            resource.prlimit(process.pid, resource.RLIMIT_NOFILE, limit)


class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        while data := self.request.recv(65536):
            self.request.sendall(data)


def transfer(port):
    data = os.urandom(2 * 1024 * 1024 + 17)
    with (
        socket.create_connection(("127.0.0.1", port), timeout=12) as s,
        concurrent.futures.ThreadPoolExecutor(1) as pool,
    ):
        send = pool.submit(s.sendall, data)
        buf = bytearray()
        while len(buf) < len(data):
            part = s.recv(65536)
            assert part, "early EOF"
            buf.extend(part)
        send.result()
        s.shutdown(socket.SHUT_WR)
        assert not s.recv(1)
        assert buf == data


def main():
    with (
        tempfile.TemporaryDirectory() as tmp,
        socketserver.ThreadingTCPServer(("127.0.0.1", 0), Echo) as echo,
    ):
        threading.Thread(target=echo.serve_forever, daemon=True).start()
        backend = "127.0.0.1:" + str(echo.server_address[1])
        with socket.socket() as a, socket.socket() as b, socket.socket() as c:
            a.bind(("127.0.0.1", 0))
            b.bind(("127.0.0.1", 0))
            c.bind(("127.0.0.1", 0))
            metrics = c.getsockname()[1]
            hub, port = a.getsockname()[1], b.getsockname()[1]
        root = Path(tmp)
        for token in ("token", "bad"):
            (root / token).write_text(secrets.token_hex(32))
            (root / token).chmod(0o600)
        common = f"""protocol = "wsmux"
hub = "127.0.0.1:{hub}"
token_file = "token"
version = "2"
stripe = true
stripe_upload = true
sessions = 4
workers = 2
dial = 3
"""
        client = common + f'role = "client"\npool = 4\nallow = ["{backend}"]\n'
        client += f'metrics_bind = "127.0.0.1:{metrics}"\n'
        server = (
            common
            + f'role = "server"\nmap = ["127.0.0.1:{port}={backend}"]\nstatus_file = "server.json"\n'
        )

        def run(cmd, config, valid=True):
            result = subprocess.run(
                [BIN, cmd, "--config", config],
                cwd=tmp,
                capture_output=True,
                timeout=15,
                check=False,
            )
            assert (result.returncode == 0) == valid, (cmd, config, result.stderr)
            return result

        for role, config in (("client", client), ("server", server)):
            (root / role).write_text(config)
            run("check", role)
            for value in (
                config.replace('protocol = "wsmux"', ""),
                config.replace("wsmux", "typo"),
                config + 'tls = "both"\n',
                config + "control_resume = true\n",
                config
                + ('ca = "missing"\n' if role == "client" else 'cert = "missing"\n'),
            ):
                (root / "invalid").write_text(value)
                run("check", "invalid", False)
        (root / "token-check").write_text(client.replace('"token"', '"candidate-token"'))
        for token, valid in (
            (secrets.token_hex(16), False),
            ("g" * 64, False),
            (secrets.token_hex(32) + "0", False),
            (secrets.token_hex(32), True),
        ):
            (root / "candidate-token").write_bytes(token.encode() + b"\r\n")
            (root / "candidate-token").chmod(0o600)
            result = run("check", "token-check", valid)
            if not valid:
                assert b"64-digit hexadecimal token" in result.stderr
            assert token.encode() not in result.stderr + result.stdout

        for config in (
            server.replace("127.0.0.1:", "0.0.0.0:", 1),
            client.replace("127.0.0.1:", "192.0.2.1:", 1),
            client + 'backups = ["[2001:db8::1]:8443"]\n',
        ):
            (root / "remote").write_text(config)
            result = run("check", "remote", False)
            assert b"allow_plaintext_remote = true" in result.stderr
            (root / "remote").write_text(config + "allow_plaintext_remote = true\n")
            run("check", "remote")

        (root / "mapped").write_text(client.replace('"127.0.0.1:', '"[::ffff:127.0.0.1]:', 1))
        run("check", "mapped")
        for config in (
            client.replace('"127.0.0.1:', '"[::ffff:0.0.0.0]:', 1),
            client + 'backups = ["[::ffff:0.0.0.0]:8443"]\n',
        ):
            (root / "mapped").write_text(config + "allow_plaintext_remote = true\n")
            run("check", "mapped", False)

        (root / "large").write_text(client + "#" + "x" * (1024 * 1024))
        assert b"configuration too large" in run("check", "large", False).stderr
        (root / "large").chmod(0o600)
        (root / "large-token").write_text(client.replace('"token"', '"large"'))
        assert b"invalid secret file" in run("check", "large-token", False).stderr
        lock = root / "server.json.lock"
        lock.mkdir()
        for cmd in ("check", "server"):
            assert b"status_file lock must be a regular file" in run(cmd, "server", False).stderr
        lock.rmdir()
        assert not (root / "server.json").exists()
        if hasattr(os, "mkfifo"):
            os.mkfifo(lock, 0o600)
            for cmd in ("check", "server"):
                assert b"status_file lock must be a regular file" in run(cmd, "server", False).stderr
            lock.unlink()
            os.mkfifo(root / "fifo", 0o600)
            assert b"configuration must be a regular file" in run("check", "fifo", False).stderr
            (root / "fifo-token").write_text(client.replace('"token"', '"fifo"'))
            assert b"invalid secret file" in run("check", "fifo-token", False).stderr
            os.mkfifo(root / "fifo.json", 0o600)
            (root / "fifo-status").write_text(server.replace('"server.json"', '"fifo.json"'))
            result = run("status", "fifo-status", False)
            assert b"status_file must be a regular WSSMux snapshot" in result.stderr

        (root / "large.json").write_bytes(b" " * (1024 * 1024 + 1))
        (root / "large-status").write_text(server.replace('"server.json"', '"large.json"'))
        assert b"status snapshot too large" in run("status", "large-status", False).stderr

        for listen, mappings, valid in (
            ("0.0.0.0:8443", ["127.0.0.1:8443"], False),
            ("127.0.0.1:8443", ["0.0.0.0:8443"], False),
            ("[::]:8443", ["[::1]:8443"], False),
            ("127.0.0.1:8443", ["127.0.0.1:8444", "0.0.0.0:8444"], False),
            ("0.0.0.0:8443", ["127.0.0.1:8444", "127.0.0.2:8444"], True),
        ):
            config = common.replace(f"127.0.0.1:{hub}", listen)
            rules = json.dumps([f"{addr}={backend}" for addr in mappings])
            (root / "listeners").write_text(
                config + f'role = "server"\nmap = {rules}\nallow_plaintext_remote = true\n'
                'allow_unrestricted_maps = true\n'
            )
            run("check", "listeners", valid)

        for listen in ("0.0.0.0", "[::]"):
            config = server.replace(f"127.0.0.1:{port}=", f"{listen}:{port}=")
            for policy, valid in (
                ("", False),
                ('map_sources = ["192.0.2.1", "2001:db8::1"]\n', True),
                ('map_sources = ["::ffff:0.0.0.0"]\n', False),
                ("allow_unrestricted_maps = true\n", True),
                ('allow_unrestricted_maps = true\nmap_sources = ["192.0.2.1"]\n', False),
            ):
                (root / "public-map").write_text(config + policy)
                run("check", "public-map", valid)

        for addr in ("0.0.0.0:9090", "127.0.0.1:0", f"127.0.0.1:{hub}", f"127.0.0.1:{port}"):
            (root / "invalid").write_text(server + f'metrics_bind = "{addr}"\n')
            run("check", "invalid", False)
        for config in (
            client.replace(f'metrics_bind = "127.0.0.1:{metrics}"', f'metrics_bind = "127.0.0.1:{hub}"'),
            client + f'backups = ["127.0.0.1:{metrics}"]\n',
            client + f'backups = ["[::ffff:127.0.0.1]:{metrics}"]\n',
            client.replace(backend, str(metrics)),
            client.replace(backend, f"127.0.0.1:{metrics}"),
            client.replace(backend, f"0.0.0.0:{metrics}"),
            client.replace(backend, f"80|[::ffff:127.0.0.1]:{metrics}"),
            client.replace(backend, f"loopback4({metrics})"),
            client.replace(backend, f"[::1]:{metrics}").replace(
                f'metrics_bind = "127.0.0.1:{metrics}"', f'metrics_bind = "[::1]:{metrics}"'
            ),
            client.replace(f'127.0.0.1:{metrics}', f'[::1]:{hub}') + 'backups = ["::1"]\n',
        ):
            (root / "invalid").write_text(config)
            assert b"metrics_bind" in run("check", "invalid", False).stderr
        (root / "distinct").write_text(client.replace(backend, f"127.0.0.2:{metrics}"))
        run("check", "distinct")
        (root / "wrong").write_text(client.replace('"token"', '"bad"'))
        assert not lock.exists()
        peers = []
        try:
            for role in ("server", "client"):
                peers.append(subprocess.Popen([BIN, role, "--config", role], cwd=tmp))
            until = time.monotonic() + 15
            while time.monotonic() < until:
                assert all(p.poll() is None for p in peers)
                if (root / "server.json").exists() and json.loads(
                    (root / "server.json").read_text()
                )["carriers"] >= 4:
                    break
                time.sleep(0.15)
            else:
                raise RuntimeError("no carrier pool")
            assert json.loads((root / "server.json").read_text())["protocol"] == "wsmux"
            assert lock.is_file()
            run("check", "server")
            assert b"cannot lock status_file" in run("server", "server", False).stderr
            assert json.loads((root / "server.json").read_text())["pid"] == peers[0].pid
            assert scrape(metrics, path="/", expected=404) == ""
            assert scrape(metrics, method="POST", expected=405) == ""
            if sys.platform == "linux":
                run("tunnel-ready", "server")
                stale = json.loads((root / "server.json").read_text())
                stale["process_start_ticks"] += 1
                (root / "stale.json").write_text(json.dumps(stale))
                (root / "stale").write_text(server.replace('"server.json"', '"stale.json"'))
                assert b"previous process" in run("tunnel-ready", "stale", False).stderr
                del stale["process_start_ticks"]
                (root / "stale.json").write_text(json.dumps(stale))
                run("status", "stale")
                for command in ("ready", "tunnel-ready"):
                    assert b"process_start_ticks" in run(command, "stale", False).stderr
                scrape_after_fd_pressure(metrics, peers[1])
            run("probe", "client")
            run("probe", "wrong", False)
            # A valid default TLS client must never retry the plaintext transport.
            ca = Path(__file__).resolve().parents[1] / "fixtures/lab-pki/root.der"
            secure = client.replace('protocol = "wsmux"', f'ca = "{ca.as_posix()}"')
            (root / "secure").write_text(secure)
            run("check", "secure")
            run("probe", "secure", False)
            (root / "invalid").write_text(secure + "allow_plaintext_remote = true\n")
            run("check", "invalid", False)
            (root / "candidate-token").write_text(secrets.token_hex(8))
            (root / "candidate-token").chmod(0o600)
            (root / "short-tls").write_text(secure.replace('"token"', '"candidate-token"'))
            assert b"token is shorter than 32 characters" in run("check", "short-tls").stderr
            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                list(pool.map(transfer, [port, port]))
            until = time.monotonic() + 6
            while time.monotonic() < until:
                stats = json.loads((root / "server.json").read_text())
                if stats["striped"] and stats["duplex"]:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("no duplex stripe observed")
            until = time.monotonic() + 6
            while time.monotonic() < until:
                body = scrape(metrics)
                assert (root / "token").read_text() not in body
                assert "127.0.0.1" not in body
                assert '# TYPE wssmux_connections gauge\n' in body
                assert '# TYPE wssmux_sent_bytes_total counter\n' in body
                sent = next(line for line in body.splitlines() if line.startswith(
                    'wssmux_sent_bytes_total{role="client"} '))
                if int(sent.split()[1]) >= 2 * (2 * 1024 * 1024 + 17):
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("missing relay traffic in metrics")
            print(
                "WSMux loopback, token validation, concurrent byte checks and half-close passed"
            )
        finally:
            for p in peers:
                if p.poll() is None:
                    p.terminate()
                p.wait(timeout=10)
            echo.shutdown()


if __name__ == "__main__":
    main()
