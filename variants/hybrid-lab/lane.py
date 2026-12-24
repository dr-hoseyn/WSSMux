"""Linux-only WAN lab. Adjust kernel pacing on this experiment's TCP carriers."""

import ctypes
import errno
import os
import platform
import socket
import struct
from pathlib import Path

from adaptive import Adaptive

PACING = getattr(socket, "SO_MAX_PACING_RATE", 47)


class LaneBudget:
    def __init__(self, balanced=False):
        self.balanced = balanced
        self.counter = Adaptive()
        self.limits = {}

    def step(self, now, users, sockets, echo):
        state = self.counter.step(now, users, sockets, echo)
        pressure = state["pressure"]
        # The same download can keep two carriers busy. Count each active
        # transport once, and let either recover without throttling the other.
        n = len(pressure)
        ceiling = 360 if n <= 2 else max(205, min(340, round(1420 / n)))
        floor = round(ceiling * 0.80)
        if self.balanced:
            # One lane may carry the entire user budget. Avoid forcing its
            # Send-Q to grow just because a different stream has a companion.
            ceiling = 360 if state["active"] <= 1 else max(322, state["rate"] + 30)
            floor = round(ceiling * 0.88)
        limits = {}
        for port, score in pressure.items():
            previous = min(ceiling, self.limits.get(port, ceiling))
            if score >= 1:
                cap = previous - (28 if score >= 3 else 14)
            elif score < 0.6:
                cap = previous + 8
            else:
                cap = previous
            limits[port] = max(floor, min(cap, ceiling))
        self.limits = limits
        state["limits"] = limits
        if not self.balanced:
            state["rate"] = 0
        return state


class Pacer:
    """Temporary per-socket caps, confined to a private lab service."""

    def __init__(self, cg, peer, hub):
        if platform.machine() != "x86_64" or platform.system() != "Linux":
            raise RuntimeError("requires Linux x86_64")
        self.cg, self.peer, self.hub = cg, str(peer), hub
        self.original = {}

    def apply(self, limits):
        pid = int((self.cg / "cgroup.procs").read_text().strip())
        proc = Path("/proc") / str(pid)
        if not (proc / "exe").samefile("tuned") or not (proc / "cwd").samefile("."):
            raise RuntimeError("unexpected lab process")
        libc = ctypes.CDLL(None, use_errno=True)
        handle = os.pidfd_open(pid)
        updated = set()
        try:
            # pidfd_getfd on x86_64. Close every duplicate in this iteration.
            for path in (proc / "fd").iterdir():
                try:
                    if not path.is_socket():
                        continue
                    fd = libc.syscall(438, handle, int(path.name), 0)
                    if fd < 0:
                        if ctypes.get_errno() == errno.EBADF:
                            continue
                        raise OSError(ctypes.get_errno(), "pidfd_getfd")
                    with socket.socket(fileno=fd) as sock:
                        if (
                            sock.family != socket.AF_INET
                            or sock.type != socket.SOCK_STREAM
                        ):
                            continue
                        if sock.getpeername() != (self.peer, self.hub):
                            continue
                        port = sock.getsockname()[1]
                        key = (port, os.fstat(fd).st_ino)
                        if port in limits:
                            if key not in self.original:
                                self.original[key] = sock.getsockopt(
                                    socket.SOL_SOCKET, PACING, 8
                                )
                            value = struct.pack("Q", limits[port] * 125000)
                        elif key in self.original:
                            value = self.original[key]
                        else:
                            continue
                        sock.setsockopt(socket.SOL_SOCKET, PACING, value)
                        if sock.getsockopt(socket.SOL_SOCKET, PACING, 8) != value:
                            raise RuntimeError("pacing cap readback mismatch")
                        updated.add(port)
                except OSError as exc:
                    if exc.errno not in (
                        errno.ENOENT,
                        errno.ECONNRESET,
                        errno.ENOTCONN,
                    ):
                        raise
        finally:
            os.close(handle)
        if set(limits) - updated:
            raise RuntimeError("carrier changed during update")
