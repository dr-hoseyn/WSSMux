import tempfile
import unittest
from pathlib import Path

from adaptive import Adaptive, Socket, parse, publish


class TestAdaptive(unittest.TestCase):
    def test_idle_echo_and_stall(self):
        ctrl = Adaptive()
        users = {"bulk": 200000, "echo": 64}
        self.assertEqual(ctrl.step(0, users, {}, [95])["rate"], 580)
        self.assertEqual(ctrl.step(1, users, {}, [95])["active"], 1)
        self.assertEqual(ctrl.step(1.5, users, {}, [])["rate"], 0)

    def test_join_leave(self):
        ctrl = Adaptive()
        users = dict.fromkeys(range(4), 200000)
        self.assertEqual(ctrl.step(0, users, {}, [95])["active"], 4)
        self.assertEqual(ctrl.step(0.5, {0: 400000}, {}, [95])["rate"], 580)
        self.assertEqual(ctrl.step(1, {}, {}, [])["active"], 0)

    def test_one_hot_carrier(self):
        ctrl = Adaptive()
        users = dict.fromkeys(range(4), 200000)
        lanes = {1: Socket(100, 0, 4000000, 96, 95)}
        first = ctrl.step(0, users, lanes, [160])
        self.assertLess(first["pressure"][1], 1)
        lanes[2] = Socket(100, 600000, 900000, 96, 95)
        second = ctrl.step(0.5, users, lanes, [160])
        self.assertLess(second["rate"], first["rate"])
        self.assertGreater(second["pressure"][2], 1)

    def test_parse(self):
        users, paths = parse(
            "ESTAB 0 0 127.0.0.1:39111 127.0.0.1:12 bytes_acked:88888\n"
            "ESTAB 0 2345 192.0.2.1:101 192.0.2.2:35445 "
            "rtt:96.5/2.1 bytes_acked:123 notsent:555 minrtt:92.5\n",
            35445,
            39111,
        )
        self.assertEqual(users, {"127.0.0.1:12": 88888})
        self.assertEqual(paths[101], Socket(123, 555, 2345, 96.5, 92.5))

    def test_control_word(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "adaptive.rate"
            publish(path, 300)
            self.assertEqual(path.read_text(), "2300000")
            publish(path, 0)
            self.assertEqual(path.read_text(), "0")

    def test_guard_latches_single_spike(self):
        ctrl = Adaptive(guard=True)
        users = dict.fromkeys(range(4), 200000)
        busy = {2: Socket(100, 550000, 900000, 96, 95)}
        first = ctrl.step(0, users, busy, [96])
        self.assertEqual(first["rate"], 258)
        for i in range(1, 5):
            users = dict.fromkeys(range(4), 200000 * (i + 1))
            self.assertEqual(ctrl.step(i / 2, users, {}, [95])["rate"], 258)
        self.assertEqual(ctrl.step(2.5, users, {}, [95])["rate"], 260)

    def test_guard_single_rate_and_idle_reset(self):
        ctrl = Adaptive(guard=True)
        self.assertEqual(ctrl.step(0, {"x": 80000}, {}, [150])["rate"], 500)
        self.assertEqual(ctrl.step(0.5, {}, {}, [])["rate"], 0)
        self.assertEqual(ctrl.step(1, {"y": 90000}, {}, [95])["rate"], 580)
