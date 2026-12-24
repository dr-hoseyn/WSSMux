"""Live lab role changes at ordered stripe boundaries, never mid-run."""

from pathlib import Path

from adaptive import Adaptive


class Switch:
    def __init__(self, budget=None, all_echo=False):
        self.all_echo = all_echo
        self.adaptive = budget if budget is not None else Adaptive()
        self.mode = "seven"
        self.bad = self.calm = self.quiet = self.age = 0

    def step(self, now, users, sockets, echo, port, mask):
        # With four echo sources require a second slow response to avoid
        # switching on one delayed packet. Retain the worst one in the trace.
        observed = sorted(echo)
        if self.all_echo and len(observed) >= 4:
            observed = observed[:-1]
        state = self.adaptive.step(now, users, sockets, observed)
        state["worst_echo"] = max(echo, default=0)
        peak = state["peak"]
        pressure = max(state["pressure"].values(), default=0)
        spare = sockets.get(port)
        busy = peak > 125 or (peak > 110 and pressure >= 1) or pressure >= 3
        if self.all_echo:
            busy = peak > 121 or (peak > 111 and pressure >= 1)
        self.bad = self.bad + 1 if busy else 0
        self.age += 1
        if self.mode == "seven":
            if (
                spare
                and state["active"] >= 3
                and (
                    self.bad >= 2 or peak > 155 or (not self.all_echo and pressure >= 4)
                )
            ):
                self.mode = "drain"
                self.quiet = 0
        elif self.mode == "drain":
            # A quiet TCP queue alone cannot authorize reuse until the
            # ordered writer has had a full sample to see the skip command.
            self.quiet = (
                self.quiet + 1
                if spare and spare.queued < 4096 and not spare.unsent
                else 0
            )
            if self.quiet >= 2:
                self.mode = "six"
                self.age = self.calm = 0
        elif self.mode == "six":
            calm = (
                mask == 3 and 0 < peak < 113 and pressure < 1 and state["active"] >= 3
            )
            self.calm = self.calm + 1 if calm else 0
            if self.age >= (6 if self.all_echo else 8) and self.calm >= (
                3 if self.all_echo else 4
            ):
                self.mode = "release"
        elif mask == 0 and echo:
            # Both split users have finished their last response on the spare.
            self.mode = "seven"
            self.age = self.bad = 0
        if "limits" in state:
            # 7+1 uses the active-user policy alone. Activate socket limits
            # only after the spare has drained, excluding interactive traffic.
            if self.mode != "six":
                state["limits"] = {}
            else:
                state["limits"].pop(port, None)
        state.update(
            mode=self.mode, port=port, mask=mask, queued=spare.queued if spare else None
        )
        return state


def publish(state):
    # Existing LAB_WEIGHTED level 4 omits every companion run on pair three.
    level = 0 if state["mode"] == "seven" else 4
    tmp = Path("auto.next")
    tmp.write_text(str(level * 10_000_000 + 2_000_000 + 1000 * state["rate"]))
    tmp.replace("auto.rate")
