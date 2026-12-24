"""Diagnostic only. Run in a new lab subdirectory inside unshare -n."""

import json
import os
import socket
import threading
import time
import lab as L


def measure(window):
    L.offload("off")
    L.transport("bbr7", window)
    L.qsetup()
    L.shape(0, 49240)
    start = threading.Event()
    stop = threading.Event()
    total = [0] * 7
    errors = []

    def transmit(sock):
        os.sched_setaffinity(0, {2, 3})
        start.wait()
        try:
            while not stop.is_set():
                sock.sendall(L.data[0])
        except OSError as exc:
            if not stop.is_set():
                errors.append(str(exc))

    def receive(sock, i):
        os.sched_setaffinity(0, {0, 1})
        buf = bytearray(L.B)
        start.wait()
        try:
            while not stop.is_set():
                n = sock.recv_into(buf)
                if n == 0:
                    raise OSError("early EOF")
                total[i] += n
        except OSError as exc:
            if not stop.is_set():
                errors.append(str(exc))

    threads = []
    sockets = []
    with socket.create_server(("10.77.0.1", 18443)) as server:
        for i in range(len(total)):
            with (
                open("/proc/self/ns/net") as home,
                open(f"/proc/{L.peer.pid}/ns/net") as other,
            ):
                os.setns(other.fileno())
                try:
                    tx = socket.create_connection(server.getsockname(), 5)
                finally:
                    os.setns(home.fileno())
            rx, _ = server.accept()
            for sock in (tx, rx):
                sock.settimeout(5)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_CONGESTION, b"bbr")
            sockets.extend([tx, rx])
            threads.extend(
                [
                    threading.Thread(target=transmit, args=(tx,), daemon=True),
                    threading.Thread(target=receive, args=(rx, i), daemon=True),
                ]
            )
    for t in threads:
        t.start()
    before = L.netstats()[0]
    begin = time.monotonic()
    start.set()
    time.sleep(20)
    end = time.monotonic()
    counts = total.copy()
    stop.set()
    after = L.netstats()[0]
    for sock in sockets:
        sock.close()
    for t in threads:
        t.join(1)
    assert min(counts) > 0 and not errors and before[1] == after[1], errors
    return dict(
        window=window,
        seconds=end - begin,
        Mbps=sum(counts) * 8e-6 / (end - begin),
        drops=after[4] - before[4],
        counts=counts,
    )


if __name__ == "__main__":
    try:
        L.setup()
        print(json.dumps(measure(int(os.environ.get("WINDOW", "0")))))
    finally:
        for proc in (getattr(L, "peer", None), getattr(L, "router", None)):
            if proc:
                proc.kill()
