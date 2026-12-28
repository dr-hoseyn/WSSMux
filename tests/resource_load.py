"""Run from repo after fixtures/generate.sh. Requires Python 3.11+, psutil."""
import concurrent.futures as futures
import json
import os
from pathlib import Path
import random
import socket
import sys
import tempfile
import time
import threading
import psutil

host = "127.0.0.1"
pki = Path("fixtures/lab-pki").resolve()


def transfer_plan(count, paced):
    if count < 1:
        raise ValueError("connection count must be positive")
    producers = min(16, count)
    # Keep the paced workload near 30 seconds even with fewer than 16 users.
    rounds = 3600 * 16 // producers if paced else 512
    return producers, rounds, 65536


def listener():
    sock = socket.socket()
    sock.settimeout(10)
    sock.bind((host, 0))
    sock.listen(256)
    return sock


def addr(sock):
    return "%s:%s" % sock.getsockname()


def read_tag(sock, batch, ends):
    with sock.makefile("rb") as reader:
        tag = reader.read(4)
    if len(tag) != 4:
        raise EOFError("incomplete connection tag")
    index = int.from_bytes(tag)
    if index not in batch or index in ends:
        raise ValueError(f"unexpected or duplicate connection tag {index}")
    return index


def receive(sock, remaining, block_size):
    while remaining:
        data = sock.recv(min(block_size, remaining))
        if not data:
            raise EOFError(f"bulk transfer ended with {remaining} bytes missing")
        remaining -= len(data)


def probe(backend, user):
    start = time.perf_counter()
    backend.sendall(b'x')
    if user.recv(1) != b'x':
        raise ValueError("missing or incorrect probe response")
    return (time.perf_counter() - start) * 1000


def steady_probes(ends, users, seed):
    # Round up to complete sweeps so every stream has equal weight.
    order = list(range(len(users)))
    rng = random.Random(seed)
    samples = []
    while len(samples) < 10_000:
        rng.shuffle(order)
        samples.extend(probe(ends[i], users[i]) for i in order)
    return samples


def run(binary, count, tmp, peers, probe_seed=None):
    paced = "--gigabit" in sys.argv
    producers, rounds, block_size = transfer_plan(count, paced)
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
        if peers[-1].poll() is not None:
            raise RuntimeError(f"{role} exited during startup")
    time.sleep(3)
    users, ends = [], {}
    for i in range(0, count, 64):
        batch = range(i, min(i+64, count))
        for j in batch:
            s = socket.create_connection(bind, timeout=10)
            users.append(s)
            s.sendall(j.to_bytes(4))
        for _ in batch:
            s, _ = backend.accept()
            s.settimeout(10)
            ends[read_tag(s, batch, ends)] = s
        if i % 1024 == 0:
            print("opened", len(users), flush=True)
            if psutil.virtual_memory().available < 384 * 1024**2:
                raise MemoryError("low host memory")

    def cpu():
        return sum(sum(p.cpu_times()[:2]) for p in peers)

    block = bytes(block_size)
    bits_per_round = producers * len(block) * 8
    interval = bits_per_round / 1e9

    def transfer(i):
        for index in range(rounds):
            if paced:
                delay = start + index * interval - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
            users[i].sendall(block)

    with futures.ThreadPoolExecutor(2 * producers) as pool:
        c, start = cpu(), time.perf_counter()
        jobs = [pool.submit(receive, ends[i], rounds * len(block), len(block))
                for i in range(producers)]
        jobs.extend(pool.submit(transfer, i) for i in range(producers))
        for job in jobs:
            job.result()
        elapsed = time.perf_counter()-start
        cores = (cpu()-c)/elapsed
    # Keep connection order without logging or sorting inside the probe loop.
    samples = [probe(ends[i], users[i]) for i in range(count)]
    ms = sorted(samples)
    result = dict(stable=count, seconds=elapsed, Mbps=rounds*bits_per_round/elapsed/1e6, cpu_cores=cores,
                  rss_MiB=sum(p.memory_info().rss for p in peers)/2**20,
                  handles_or_fds=sum((p.num_handles() if os.name == "nt" else p.num_fds())
                                     for p in peers),
                  p50_ms=ms[count//2], p95_ms=ms[count*95//100], p99_ms=ms[count*99//100],
                  one_way_ms=samples)
    if probe_seed is not None:
        result.update(probe_seed=probe_seed, steady_one_way_ms=steady_probes(ends, users, probe_seed))
    print(json.dumps(result), flush=True)
    # The interleaved comparison keeps both ends open after the warmup.
    return [(ends[i], users[i]) for i in range(count)]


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
                seed = int(sys.argv[sys.argv.index("--probe-seed") + 1]) if "--probe-seed" in sys.argv else None
                run(sys.argv[1], int(sys.argv[2]), Path(d), peers, seed)
            finally:
                stop()
                for p in peers:
                    p.wait()
    finally:
        timer.cancel()
