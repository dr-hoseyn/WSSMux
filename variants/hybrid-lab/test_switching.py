import unittest

from adaptive import Socket
from lane import LaneBudget
from switching import Switch
from verify_switch import bulk_ports, pinned_ports


class SwitchingTests(unittest.TestCase):
    def test_pins_ignore_order(self):
        rows = ["LABPIN 2 5 6", "LABPIN 3 7 0", "LABPIN 1 3 4", "LABPIN 0 1 2"]
        self.assertEqual(pinned_ports(rows, True), list(range(1, 8)))
        with self.assertRaises(ValueError):
            pinned_ports(rows, False)
        rows[0] = "LABPIN 2 5 0"
        self.assertEqual(pinned_ports(rows, False), [1, 2, 3, 4, 5, 7])
        for bad in ["LABPIN 3 1 0", "LABPIN 2 7 0", "LABPIN 3 7 8"]:
            with self.assertRaises(ValueError):
                pinned_ports([rows[0], bad, *rows[2:]], False)

    def test_bulk_admission(self):
        lines = [
            ["LABMAP", "bulk", str(x), str(y)]
            for x, y in [(1, 2), (3, 4), (5, 6), (7, 0)]
        ]
        self.assertEqual(bulk_ports(lines)[5], 6)
        lines[3][2] = "1"
        with self.assertRaises(ValueError):
            bulk_ports(lines)

    def setUp(self):
        self.ctrl = Switch()
        self.tick = 0

    def sample(self, peak=100, queued=0, mask=0, users=4, available=True):
        self.tick += 1
        lanes = {7: Socket(100, 0, queued, 97, 95)} if available else {}
        lanes[2] = Socket(self.tick * 100000, 0, 100000, 98, 95)
        return self.ctrl.step(
            self.tick / 2,
            dict.fromkeys(range(users), self.tick * 100000),
            lanes,
            [peak] if peak else [],
            7,
            mask,
        )["mode"]

    def test_idle_and_missing(self):
        self.assertEqual(self.sample(190, users=1), "seven")
        self.assertEqual(self.sample(190, available=False), "seven")

    def test_debounce(self):
        self.assertEqual(self.sample(130), "seven")
        self.assertEqual(self.sample(100), "seven")
        self.assertEqual(self.sample(130), "seven")
        self.assertEqual(self.sample(130), "drain")

    def test_drain_and_release(self):
        self.assertEqual(self.sample(190), "drain")
        self.assertEqual(self.sample(), "drain")
        self.assertEqual(self.sample(queued=50000), "drain")
        self.assertEqual(self.sample(), "drain")
        self.assertEqual(self.sample(), "six")
        for _ in range(7):
            self.assertEqual(self.sample(mask=3), "six")
        self.assertEqual(self.sample(mask=3), "release")
        self.assertEqual(self.sample(mask=1), "release")
        self.assertEqual(self.sample(peak=0), "release")
        self.assertEqual(self.sample(), "seven")

    def test_only_limit_bulk_in_six(self):
        ctrl = Switch(LaneBudget(balanced=True))
        for t, peak in enumerate([190, 100, 100]):
            state = ctrl.step(
                t / 2,
                dict.fromkeys(range(4), 100000 * (1 + t)),
                {p: Socket((t + 1) * 100000, 0, 20, 96, 95) for p in (1, 7)},
                [peak],
                7,
                0,
            )
            self.assertEqual(set(state["limits"]), {1} if t == 2 else set())

    def test_multi_echo_filters_single_outlier(self):
        ctrl = Switch(all_echo=True)
        for t, delays in enumerate([[95, 96, 98, 220], [98, 99, 180, 190]]):
            state = ctrl.step(
                t / 2,
                dict.fromkeys(range(4), 100000 * (1 + t)),
                {7: Socket(100000, 0, 500000, 96, 95)},
                delays,
                7,
                0,
            )
            self.assertEqual(state["peak"], sorted(delays)[-2])
            self.assertEqual(state["worst_echo"], max(delays))
            self.assertEqual(state["mode"], "seven" if t == 0 else "drain")
