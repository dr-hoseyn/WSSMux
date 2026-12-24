import unittest

from adaptive import Socket
from redistribute import Redistribute
from verify_lanes import verify


class RedistributionTests(unittest.TestCase):
    def setUp(self):
        self.ctrl = Redistribute()
        self.ports = tuple(range(1, 7))
        self.now = 0
        self.acked = dict.fromkeys(range(1, 9), 0)

    def sample(self, hot=(), peak=100, ports=None):
        self.now += 0.5
        sockets = {}
        for p in self.acked:
            self.acked[p] += 0 if p in hot else 20000000
            q = 2000000 if p in hot else 0
            sockets[p] = Socket(self.acked[p], q, q + 200000, 98, 97)
        users = {i: int(self.now * 10000000) for i in range(4)}
        return self.ctrl.step(self.now, users, sockets, [peak], ports or self.ports)

    def test_reserve_does_not_spend_on_echoes(self):
        self.ctrl = Redistribute(reserve=True)
        s = self.sample([5, 7, 8])
        self.assertEqual(set(s["limits"]), set(self.ports))
        self.assertEqual(s["budget"], 1580)
        self.assertLess(s["limits"][5], 330)
        self.assertGreater(s["limits"][1], 230)
        self.assertLessEqual(sum(s["limits"].values()), 1580)
        for _ in range(10):
            s = self.sample(self.ports, peak=250)
        self.assertGreaterEqual(s["limits"][1], 207)
        self.assertGreaterEqual(s["limits"][5], 297)
        self.assertLess(s["rate"], 315)

    def test_audit_rejects_pair_swap(self):
        lines = [f"LABMAP echo {p} 0" for p in (7, 8, 7, 8)]
        lines.extend(
            f"LABMAP bulk {p} {q}" for p, q in [(1, 2), (3, 4), (5, 0), (6, 0)]
        )
        sample = {
            "ports": list(self.ports),
            "limits": dict.fromkeys(map(str, self.ports), 100),
            "budget": 1200,
        }
        run = {"id": "6040", "mode": "reserve", "control": [sample]}
        self.assertEqual(verify(lines, [run]), 1)
        sample["ports"] = [1, 3, 2, 4, 5, 6]
        with self.assertRaises(ValueError):
            verify(lines, [run])

    def test_move_from_stressed_pair(self):
        s = self.sample([1, 7, 8])
        caps = s["limits"]
        self.assertEqual(set(caps), set(self.ports))
        self.assertEqual(caps[1], caps[2])
        self.assertLess(caps[1] + caps[2], s["budget"] / 4)
        self.assertGreater(caps[3] + caps[4], s["budget"] / 4)
        self.assertLessEqual(sum(caps.values()), s["budget"])
        for _ in range(14):
            s = self.sample()
        self.assertLessEqual(abs(2 * s["limits"][1] - s["limits"][5]), 1)

    def test_hold_spare_under_global_pressure(self):
        s = self.sample(self.ports, peak=240)
        self.assertLess(sum(s["limits"].values()), s["budget"])
        self.assertLessEqual(s["budget"], 1140)

    def test_reject_stale_or_invalid_mapping(self):
        self.sample()
        for bad in ((1, 1, 3, 4, 5, 6), (1, 2, 3, 4, 5, 9), (1, 2, 3, 4, 6, 5), (1, 2)):
            with self.assertRaises(ValueError):
                self.sample(ports=bad)
