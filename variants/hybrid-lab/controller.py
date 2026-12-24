"""Shared feedback loop. Throughput/rates in Mbps. RTT in ms."""

import math
from pathlib import Path


def publish(per_user):
    tmp = Path("rate.next")
    tmp.write_text(str(round(1000 * per_user)))
    tmp.replace("rate")


def pct(a, q):
    return sorted(a)[max(0, math.ceil(q * len(a)) - 1)]


def queue_bytes(pid, port=18443):
    # Linux TCP send queue includes sent bytes awaiting TCP ACK.
    queues = []
    for line in Path(f"/proc/{pid}/net/tcp").read_text().splitlines()[1:]:
        f = line.split()
        if f[3] == "01" and int(f[2].split(":")[1], 16) == port:
            queues.append(int(f[4].split(":")[0], 16))
    return sum(queues), len(queues)


class Control:
    def __init__(self, n, mode, baseline):
        self.n = n
        self.mode = mode
        self.base = baseline
        self.rate = 150.0 if mode == "fast" else 530.0
        self.since = 0
        self.congested = 0
        self.history = []
        self.low = False
        self.bad = 0
        self.calm = 0
        self.active = False
        self.good = 0.0
        self.pause = 0

    def step(self, lat, queue, instant, oldest):
        self.good = 0.7 * self.good + 0.3 * instant if self.good else instant
        # subtract estimated bandwidth-delay product and one segment of work per lane
        excess = max(0, queue - self.good * 125 * self.base - 2 * self.n * 65536)
        delay = excess / (125 * max(10, self.good))
        p90 = pct(lat, 0.90) if lat else oldest
        margin = p90 - self.base
        reason = "hold"
        if self.mode == "gate":
            # 0 is an explicit switch back to native completion semantics,
            # never a zero bandwidth grant. Keep observing while bypassed.
            self.since += 1
            rtt_busy = oldest > self.base + 55 or margin > 22
            bad = delay > 32 and (rtt_busy or self.n >= 4 and delay > 100)
            self.bad = min(6, self.bad + 1) if bad else max(0, self.bad - 1)
            self.calm = self.calm + 1 if delay < 15 and margin < 17 else 0
            if not self.active:
                self.rate = 0
                reason = "bypass"
                if self.since > 3 and self.bad >= 3:
                    self.active = True
                    self.rate = max(4 * self.n, self.good * 1.12)
                    reason = "engage"
            elif self.calm >= 6:
                self.rate = 0
                self.active = False
                self.bad = 0
                reason = "release"
            elif delay > 80 and self.bad >= 2:
                self.rate = max(
                    4 * self.n, self.rate * 0.87, min(self.rate, self.good * 0.98)
                )
                reason = "drain"
            elif delay < 20 and margin < 22:
                self.rate = min(1200, self.rate * 1.18 + 3)
                reason = "probe"
            elif delay > 35 and rtt_busy:
                self.rate = max(4 * self.n, self.rate * 0.97)
                reason = "rtt"
            elif self.good > self.rate * 0.90:
                self.rate = min(1200, self.rate * 1.035)
                reason = "follow"
        elif self.mode == "fast":
            self.since += 1
            self.history = (self.history + [max(oldest, p90)])[-6:]
            tail = max(self.history) - self.base
            # One long RTT can be an individual retransmit. Drain only if
            # corroborated by the queue or recurring high latency.
            self.congested = (
                min(10, self.congested + 1)
                if delay > 35
                else max(0, self.congested - 1)
            )
            shared = self.n >= 4
            if self.congested >= 2 and self.good < 300:
                self.low = True
            if self.good > 420 and delay < 12:
                self.low = False
            ceiling = 1300 if shared else 1000
            limit = 56 if shared else 30
            if self.low:
                # Small flows sharing a busy carrier need a drain interval.
                if delay > 60 and self.congested >= 2:
                    factor = 0.78 if shared and tail > 90 else 1.07
                    self.rate = max(
                        3 * self.n, min(self.rate * 0.90, self.good * factor)
                    )
                    reason = "drain"
                    self.pause = 1
                elif self.pause:
                    self.pause -= 1
                elif delay < 16 and (not shared or margin < 28):
                    self.rate = min(ceiling, self.rate * 1.17 + 2)
                    reason = "probe"
                elif delay > 32 and margin > limit:
                    self.rate = max(3 * self.n, self.rate * 0.93)
                    reason = "rtt"
                else:
                    self.rate = max(self.rate, min(self.good * 1.04, ceiling))
            elif self.since < 3 and delay < 30:
                self.rate = min(ceiling, self.rate * 2.15)
                reason = "ramp"
            elif delay > 28 or (margin > limit and self.since > 2):
                self.rate = max(30, self.rate * 0.84)
                self.pause = 1
                reason = "queue" if delay > 28 else "rtt"
            elif self.pause:
                self.pause -= 1
            elif delay < 16 and margin < limit * 0.82:
                self.rate = min(ceiling, self.rate * 1.18 + 12)
                reason = "probe"
            elif tail > 2 * limit and delay > 10:
                self.rate = max(30, self.rate * 0.94)
                reason = "tail"
        elif self.mode == "native":
            self.rate = 0.0
        elif self.mode == "fixed":
            self.rate = 370.0
        else:
            urgent = oldest > self.base + 70 or margin > 31 or delay > 38
            busy = margin > 17 or delay > 13
            if urgent or busy:
                self.rate = max(
                    6 * self.n,
                    self.rate * (0.74 if urgent else 0.93),
                    min(self.rate, self.good * 1.08),
                )
                self.pause = 2
                reason = "queue" if delay > 13 else "rtt"
            elif self.pause:
                self.pause -= 1
            elif margin < 13 and delay < 9:
                self.rate = min(1100, self.rate * 1.09 + 5)
                reason = "probe"
        publish(self.rate / self.n)
        return [
            round(x, 3) for x in (self.rate, self.good, p90, queue, delay, oldest)
        ] + [reason]


class Dynamic:
    def __init__(self, n, base):
        self.n = n
        self.base = base
        self.k = 0
        self.good = 0
        self.calm = 0
        self.bad = 0
        self.rate = 0
        self.cool = 0

    def step(self, lat, q, instant, oldest):
        self.good = (0.65 * self.good + 0.35 * instant) if self.good else instant
        p = pct(lat, 0.99) if lat else oldest
        extra = max(0, q - self.good * 125 * self.base - 2 * self.n * 65536) / (
            125 * max(10, self.good)
        )
        hot = max(p, oldest) > self.base * 1.10 + 3 or extra > 22
        self.calm = 0 if hot else self.calm + 1
        self.cool = max(0, self.cool - 1)
        if self.n >= 3 and hot and self.k < 2:
            self.k += 1
            self.cool = 4
        elif self.calm >= 6 and self.k:
            self.k -= 1
            self.calm = 0
            self.rate = 0
        # Apply pacing only for persistent excess delay AND latency at full isolation.
        self.bad = (
            self.bad + 1
            if (self.k == 2 or self.n == 2)
            and not self.cool
            and extra > 35
            and max(p, oldest) > self.base + 55
            else 0
        )
        if self.bad >= 3:
            self.rate = max(
                12, min(self.rate * 0.92 if self.rate else 1000, self.good * 1.04)
            )
        elif self.rate:
            self.rate = min(1100, self.rate * 1.08 + 4)
            if self.bad == 0 and (self.rate > self.good * 1.35 or self.calm >= 2):
                self.rate = 0
        publish(self.k * 10000 + self.rate / self.n)
        return [round(x, 3) for x in (self.rate, self.good, p, q, extra, oldest)] + [
            "reserve" + str(self.k)
        ]


class Weighted:
    """Level 0..4 -> 100..0 percent of the third download's secondary runs."""

    def __init__(self, n, base):
        self.n = n
        self.base = base
        self.level = 0
        self.good = 0.0
        self.rate = 0.0
        self.bad = self.calm = self.full = self.stress = 0
        self.split = False

    def step(self, lat, q, instant, oldest):
        self.good = 0.65 * self.good + 0.35 * instant if self.good else instant
        p = pct(lat, 0.99) if lat else oldest
        extra = max(0, q - self.good * 125 * self.base - 2 * self.n * 65536) / (
            125 * max(10, self.good)
        )
        peak = max(p, oldest)
        hot = peak > 1.10 * self.base + 3
        self.bad = self.bad + 1 if hot else 0
        self.calm = self.calm + 1 if not hot and extra < 22 else 0
        if self.bad >= 2 or (extra > 32 and self.level < 2 and self.n == 4):
            self.level = (
                min(4 if self.bad >= 2 else 2, self.level + 1) if self.level < 4 else 4
            )
        elif self.calm >= 5 and self.level:
            self.split = False
            self.level -= 1
            self.calm = 0
        self.full = self.full + 1 if self.level == 4 else 0
        # One sample to drain the side before using its warm echo stream.
        if self.full >= 2:
            self.split = True
        self.stress = (
            self.stress + 1
            if self.split and extra > 35 and peak > self.base + 55
            else 0
        )
        if self.stress >= 3:
            self.rate = max(
                12, min(self.rate * 0.92 if self.rate else 1000, self.good * 1.04)
            )
        elif self.rate:
            self.rate = min(1100, self.rate * 1.08 + 4)
            if not self.split or self.rate > self.good * 1.35 or self.calm >= 2:
                self.rate = 0
        publish(self.level * 10000 + self.rate / self.n)
        return [round(x, 3) for x in (self.rate, self.good, p, q, extra, oldest)] + [
            "split" if self.split else "level" + str(self.level)
        ]


class Hybrid:
    """One aggregate controller. Zero target means synchronous unrestricted writes."""

    def __init__(self, window_guard=False):
        self.window_guard = window_guard
        self.boost = 0
        self.recent = []
        self.target = 0
        self.pressure = 0
        self.cool = 0
        self.drain = 0

    def step(self, lat, q, instant, oldest):
        p = pct(lat, 0.90) if lat else oldest
        peak = max(p, oldest)
        if self.window_guard:
            # With a bounded advertised window, local queued bytes include a
            # large unsent backlog. Only pace when echo delay confirms pressure.
            if peak > 110 or (peak > 75 and q > 16_000_000):
                self.cool = 3
            elif self.cool and peak < 65:
                self.cool -= 1
            target = 1120 if self.cool else 0
            publish(2000 + target / 4 if target else 0)
            return [target, instant, p, q, 0, oldest, "guard" if target else "open"]
        import os

        self.recent = (self.recent + [instant])[-10:]
        if os.getenv("BOOST"):
            if peak > 135 or q > 21000000:
                self.boost = 0
            elif len(self.recent) == 10 and sum(self.recent) < 9310 and peak < 95:
                self.boost = 20
            if self.boost:
                self.boost -= 1
                self.pressure = self.cool = self.drain = self.target = 0
                publish(0)
                return [0, instant, p, q, 0, oldest, "boost"]
        busy = q > 10500000 or (peak > 68 and q > 6500000)
        self.pressure = self.pressure + 1 if busy else 0
        if self.drain:
            self.drain -= 1
            if not self.drain:
                self.cool = 3
        elif not self.cool and (self.pressure >= 4 or (peak > 95 and q > 13000000)):
            self.drain = 2
            self.pressure = 0
        elif self.cool:
            self.cool -= 1
        if self.drain:
            self.target = 1240
            publish(self.target / 4)
            mode = "admit"
        elif q < 5700000 and peak < 65:
            self.target = 0
            publish(0)
            mode = "free"
        else:
            if busy:
                self.target = max(1070, (self.target or 1190) - 40)
            else:
                self.target = min(1280, (self.target or 1190) + 20)
            publish(2000 + self.target / 4)
            mode = "direct"
        return [self.target, instant, p, q, 0, oldest, mode]
