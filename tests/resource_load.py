"""Run from repo after fixtures/generate.sh. Requires Python 3.11+, psutil."""
import concurrent.futures as futures
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import threading
import psutil

host = "127.0.0.1"
pki = Path("fixtures/lab-pki").resolve()
socket.setdefaulttimeout(10)


def listener():
    sock = socket.socket()
    sock.bind((host, 0))
    sock.listen(256)
    return sock


def addr(sock):
    return "%s:%s" % sock.getsockname()


def run(binary, count, tmp, peers):
    backend = listener()
    with listener() as a, listener() as b:
        hub, bind = addr(a), b.getsockname()
        mapping = addr(b) + "=" + addr(backend)
    token = tmp / "token"
    token.write_text(os.urandom(24).hex())
    token.chmod(0o600)
    for role in ("server", "client"):
        cfg = dict(role=role, hub=hub, token_file=str(token), sessions=16,
                   pool=16, limit=30000, per=2048, workers=4, version="2",
                   status_file=str(tmp / (role + ".json")))
        if role == "server":
            cfg.update(cert=str(pki/"valid.der"), key=str(pki/"valid-key.der"), map=[mapping])
        else:
            cfg.update(name="test.local", ca=str(pki/"root.pem"), allow=[addr(backend)])
        path = tmp / (role + ".toml")
        path.write_text("\n".join(f"{k} = {json.dumps(v)}" for k, v in cfg.items()))
        peers.append(psutil.Popen([binary, role, "--config", path]))
        time.sleep(.3)
        assert peers[-1].poll() is None
    time.sleep(3)
    users, ends = [], {}
    for i in range(0, count, 64):
        batch = range(i, min(i+64, count))
        for j in batch:
            s = socket.create_connection(bind)
            users.append(s)
            s.sendall(j.to_bytes(4))
        for _ in batch:
            s, _ = backend.accept()
            s.settimeout(10)
            with s.makefile("rb") as reader:
                tag = reader.read(4)
            assert len(tag) == 4
            ends[int.from_bytes(tag)] = s
        if i % 1024 == 0:
            print("opened", len(users), flush=True)
            if psutil.virtual_memory().available < 384 * 1024**2:
                raise MemoryError("low host memory")
    assert len(ends) == count

    def cpu():
        return sum(sum(p.cpu_times()[:2]) for p in peers)

    block = bytes(65536)
    # With pacing, distribute a decimal gigabit per second over 16 producers.
    paced = "--gigabit" in sys.argv
    rounds = 3600 if paced else 512
    interval = 16 * len(block) * 8 / 1e9

    def transfer(i):
        for index in range(rounds):
            if paced:
                delay = start + index * interval - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
            users[i].sendall(block)

    def receive(i):
        remaining = rounds * len(block)
        while remaining:
            n = len(ends[i].recv(len(block)))
            assert n
            remaining -= n

    with futures.ThreadPoolExecutor(32) as pool:
        c, start = cpu(), time.perf_counter()
        jobs = [pool.submit(f, i) for f in (receive, transfer) for i in range(16)]
        ms = []
        i = 16
        while not all(job.done() for job in jobs):
            t = time.perf_counter()
            ends[i].sendall(b'x')
            assert users[i].recv(1) == b'x'
            ms.append((time.perf_counter() - t) * 1000)
            i = 16 if i + 1 == count else i + 1
            time.sleep(.002)
        for job in jobs:
            job.result()
        elapsed = time.perf_counter()-start
        cores = (cpu()-c)/elapsed
    print("loaded samples", len(ms))
    ms.sort()
    print(json.dumps(dict(stable=count, seconds=elapsed, Mbps=8*rounds*16*len(block)/elapsed/1e6, cpu_cores=cores,
                          rss_MiB=sum(p.memory_info().rss for p in peers)/2**20,
                          handles_or_fds=sum((p.num_handles() if os.name == "nt" else p.num_fds())
                                             for p in peers),
                          p50_ms=ms[len(ms)//2], p95_ms=ms[len(ms)*95//100], p99_ms=ms[len(ms)*99//100])), flush=True)


if __name__ == "__main__":
    peers = []

    def stop():
        for p in peers:
            if p.poll() is None:
                p.kill()

    timer = threading.Timer(570, stop)
    timer.start()
    try:
        with tempfile.TemporaryDirectory() as d:
            try:
                run(sys.argv[1], int(sys.argv[2]), Path(d), peers)
            finally:
                stop()
                for p in peers:
                    p.wait()
    finally:
        timer.cancel()
