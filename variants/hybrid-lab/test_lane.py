import unittest

from adaptive import Socket
from lane import LaneBudget


class LaneTests(unittest.TestCase):
    def test_isolated_pressure(self):
        ctrl = LaneBudget()
        lanes = {1: Socket(1, 0, 500000, 95, 95), 2: Socket(1, 800000, 960000, 95, 95)}
        state = ctrl.step(0, {"a": 100000}, lanes, [95])
        self.assertEqual(state["limits"], {1: 360, 2: 346})
        self.assertEqual(state["rate"], 0)
        lanes[2] = lanes[1]
        self.assertEqual(ctrl.step(0.5, {"a": 200000}, lanes, [95])["limits"][2], 354)

    def test_idle_socket_and_leave(self):
        ctrl = LaneBudget()
        lanes = {1: Socket(100, 0, 128, 95, 95), 2: Socket(900000, 0, 150000, 95, 95)}
        state = ctrl.step(0, {"a": 900000}, lanes, [95])
        self.assertEqual(state["limits"], {2: 360})
        self.assertEqual(ctrl.step(0.5, {}, {}, [])["limits"], {})

    def test_bounds_and_fairness(self):
        for balanced in (True, False):
            ctrl = LaneBudget(balanced)
            for i in range(10):
                users = dict.fromkeys(range(4), 100000 * (i + 1))
                lanes = dict.fromkeys(range(6), Socket(1, 2000000, 4000000, 125, 95))
                state = ctrl.step(i * 0.5, users, lanes, [125])
            self.assertEqual(len(state["limits"]), 6)
            if balanced:
                self.assertEqual(state["rate"], 260)
                self.assertEqual(set(state["limits"].values()), {283})
            else:
                self.assertEqual(set(state["limits"].values()), {190})
