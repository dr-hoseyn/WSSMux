"""Private lab CPU budget. Restrict only the WSSMux child processes."""

from pathlib import Path
import os, time


class Capacity:
    def __init__(self, mode, procs):
        self.mode = mode
        self.active = "d" in mode
        self.fixed = "f" in mode
        self.open = False
        self.credit = 0.0
        self.recent = []
        self.cpusec = 0.0
        self.target = 3.94
        self.hot = 0
        self.procs = procs
        if self.fixed or self.active or "r" in mode or "u" in mode:
            self.place(False)

    def place(self, wide):
        for role, proc in enumerate(self.procs):
            base = 2 * role
            pool = {base, base + 1}
            if role and wide and "u" not in self.mode:
                pool.add(4)
            workers = sorted(
                int(p.name)
                for p in Path(f"/proc/{proc.pid}/task").iterdir()
                if (p / "comm").read_text().strip() == "wssmux-net"
            )
            if len(workers) < int(self.mode[role]):
                raise RuntimeError((workers, self.mode, role))
            for idx, tid in enumerate(workers[: int(self.mode[role])]):
                mask = pool
                if self.fixed and (idx < 2 or wide):
                    mask = {base + idx}
                if os.sched_getaffinity(tid) != mask:
                    os.sched_setaffinity(tid, mask)
        if "u" in self.mode:
            aux = [
                int(p.name)
                for p in Path(f"/proc/{self.procs[1].pid}/task").iterdir()
                if (p / "comm").read_text().strip() == "lab-aux"
            ]
            assert len(aux) == 1, aux
            os.sched_setaffinity(aux[0], {4} if wide or not self.active else {2, 3})
        self.open = wide

    def step(self, dt, cpu, mbps, rtt, q):
        start = time.process_time()
        used = cpu / dt
        if self.active:
            self.credit = max(-0.7, min(0.65, self.credit + self.target * dt - cpu))
            self.recent = (self.recent + [mbps])[-5:]
            good = sum(self.recent) / len(self.recent)
            if rtt > 92 or q > 18000000:
                self.hot = 2
            elif self.hot:
                self.hot -= 1
            should = (
                not self.hot
                and good < 922
                and self.credit >= (0.045 if self.open else 0.16)
            )
            if should != self.open:
                self.place(should)
        self.cpusec += time.process_time() - start
        return [round(used, 3), int(self.open), round(self.credit, 4), self.cpusec]
