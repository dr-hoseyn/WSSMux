import unittest
from unittest.mock import patch

from controller import Hybrid


@patch("controller.publish")
class GuardTest(unittest.TestCase):
    def test_queue_alone_does_not_trigger_pacing(self, publish):
        state = Hybrid(window_guard=True)
        row = state.step([40], 20_000_000, 850, 10)
        self.assertEqual(row[-1], "open")
        publish.assert_called_once_with(0)

    def test_pending_probe_triggers_without_completed_samples(self, publish):
        state = Hybrid(window_guard=True)
        row = state.step([], 0, 850, 125)
        self.assertEqual(row[-1], "guard")
        publish.assert_called_once_with(2280)

    def test_release_requires_three_low_delay_samples(self, publish):
        state = Hybrid(window_guard=True)
        modes = [
            state.step([delay], 17_000_000, 850, 0)[-1]
            for delay in (80, 60, 70, 60, 60)
        ]
        self.assertEqual(modes, ["guard"] * 4 + ["open"])
        publish.assert_called_with(0)


if __name__ == "__main__":
    unittest.main()
