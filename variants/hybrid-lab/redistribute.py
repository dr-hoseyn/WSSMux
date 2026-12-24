"""Paired and single bulk sockets share a bounded pacing budget, in Mbps."""

from adaptive import Adaptive


class Redistribute:
    balanced = True

    def __init__(self, reserve=False):
        self.reserve = reserve
        self.counter = Adaptive()
        self.previous = {}
        self.last = None
        self.stress = {}
        self.ports = None

    def step(self, now, users, sockets, echo, ports):
        ports = tuple(ports)
        if len(set(ports)) != 6 or len(ports) != 6 or not set(ports) <= sockets.keys():
            raise ValueError("missing or duplicate reserved bulk carrier")
        if self.ports is not None and ports != self.ports:
            raise ValueError("changed carrier assignment")
        self.ports = ports
        bulk = {p: sockets[p] for p in ports}
        state = self.counter.step(now, users, bulk, echo)
        elapsed = now - self.last if self.last is not None else 0
        self.last = now
        peak = state["peak"]
        # Keep spare application headroom for the single-path users that
        # can accept more work. Cap the sum separately at socket level.
        nominal = min(320, state["rate"] + 20)
        if peak > 135 or not peak:
            nominal = min(285, nominal)
        if self.reserve:
            # Keep the application near its original budget. Leave the kernel
            # room to clear backlogs on alternating runs and retransmit.
            state["rate"] = min(315, state["rate"] + (15 if 0 < peak < 112 else 0))
            nominal = state["rate"]
        else:
            state["rate"] = min(350, nominal + 30)
        delivered = {}
        for i, p in enumerate(ports):
            sock = bulk[p]
            delta = max(0, sock.acked - self.previous.get(p, sock.acked))
            delivered[p] = round(delta * 8e-6 / elapsed, 2) if elapsed else 0
            self.previous[p] = sock.acked
            pressure = state["pressure"].get(p, 0)
            slow = elapsed and delivered[p] < nominal * (0.36 if i < 4 else 0.72)
            # Ignore a single slow ACK interval without backlog.
            value = min(1, pressure / 3)
            if slow and sock.unsent > 131072:
                value = 1
            self.stress[p] = 0.5 * self.stress.get(p, 0) + 0.5 * value
        # The cursor alternates equal runs. Reducing one leg alone would
        # create a backlog on its partner, so move both caps together.
        groups = (ports[:2], ports[2:4], ports[4:5], ports[5:])
        stress = [max(self.stress[p] for p in g) for g in groups]
        if self.reserve:
            # Keep headroom for the bursts on each half of a pair.
            base = [460, 460, 330, 330]
            ceilings = [v + 40 for v in base]
            discount = 0.10
        else:
            base = [nominal] * 4
            ceilings = [360] * 4
            discount = 0.18
        total = sum(base)
        budgets = [
            v - round(discount * v * x) for v, x in zip(base, stress, strict=True)
        ]
        spare = total - sum(budgets)
        for i in sorted(range(4), key=stress.__getitem__):
            if stress[i] >= 0.35 or not spare:
                break
            extra = min(spare, ceilings[i] - budgets[i])
            budgets[i] += extra
            spare -= extra
        limits = {
            p: cap // len(g) for g, cap in zip(groups, budgets, strict=True) for p in g
        }
        state.update(limits=limits, budget=total, delivered=delivered, ports=ports)
        return state
