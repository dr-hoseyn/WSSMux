"""Sender-side controller for the isolated Linux WAN lab (Mbps, bytes, ms)."""

import re
import subprocess
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Socket:
    acked: int
    unsent: int
    queued: int
    rtt: float
    minimum: float


def parse(text, hub, backend):
    users, carriers = {}, {}
    for line in text.splitlines():
        fields = line.split()
        if len(fields) < 5 or fields[0] != "ESTAB":
            continue
        local, peer = (int(x.rsplit(":", 1)[1]) for x in fields[3:5])
        stats = dict(re.findall(r"\b(\w+):([\d.]+)", line))
        acked = int(stats.get("bytes_acked", 0))
        if local == backend:
            users[fields[4]] = acked
        elif peer == hub:
            carriers[local] = Socket(
                acked,
                int(stats.get("notsent", 0)),
                int(fields[2]),
                float(stats.get("rtt", 0)),
                float(stats.get("minrtt", 0)),
            )
    return users, carriers


def snapshot(hub, backend):
    output = subprocess.check_output(
        ["ss", "-HtOin", f"( dport = :{hub} or sport = :{backend} )"],
        text=True,
        timeout=0.35,
    )
    return parse(output, hub, backend)


class Adaptive:
    """One direct-write budget shared equally by recently active downloads."""

    def __init__(self, guard=False):
        self.guard = guard
        self.hold = 0
        self.previous = {}
        self.last = {}
        self.old = {}
        self.target = 1080 if self.guard else 1150
        self.busy = 0

    def step(self, now, users, carriers, echo):
        # Keep a stalled transfer in the divisor for two additional samples.
        # Small echoes never count. Remove closed sockets immediately.
        for key, total in users.items():
            if total - self.previous.get(key, 0) >= 65536:
                self.last[key] = now
        self.previous = users.copy()
        self.last = {k: t for k, t in self.last.items() if k in users and now - t < 1.5}
        active = len(self.last)
        pressure = {}
        for port, s in carriers.items():
            # Ignore idle control and interactive paths. Send-Q includes BDP.
            delta = s.acked - self.old.get(port, s.acked)
            if delta < 65536 and s.queued < 65536:
                continue
            inflation = max(0, s.rtt - s.minimum) if s.minimum else 0
            pressure[port] = round(max(s.unsent / 524288, inflation / 20), 3)
        self.old = {p: s.acked for p, s in carriers.items()}
        worst = max(pressure.values(), default=0)
        hot = sum(v >= 1 for v in pressure.values())
        peak = max(echo, default=0)
        congested = (worst >= 1 and peak > 115) or hot >= 3 or worst >= 4
        self.busy = min(3, self.busy + 1) if congested else 0
        if not active:
            self.target = 1080 if self.guard else 1150
            self.busy = self.hold = 0
            rate = 0
        else:
            if self.guard:
                # The echo may lag a queue spike by one sampling interval.
                if worst >= 1 or peak > 125:
                    self.hold = 4
                    self.target = max(1000, self.target - 50)
                elif self.hold:
                    self.hold -= 1
                elif 0 < peak < 110:
                    self.target = min(1120, self.target + 10)
            elif self.busy >= 2 or (peak > 150 and hot):
                self.target = max(1040, self.target - 65)
            elif not congested and 0 < peak < 112:
                self.target = min(1200, self.target + 20)
            rate = min(580, round(self.target / active))
            if self.guard and active == 1 and self.hold:
                rate = min(rate, 500)
        return {"active": active, "rate": rate, "pressure": pressure, "peak": peak}


def publish(path, rate):
    # Existing lab encoding, zero disables pacing. Rust ignores stale files.
    path = Path(path)
    tmp = path.with_suffix(".next")
    tmp.write_text(str(2_000_000 + 1000 * rate if rate else 0))
    tmp.replace(path)
