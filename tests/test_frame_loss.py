import random
import unittest
from unittest.mock import Mock

from frame_loss import FrameLoss


class LossTests(unittest.TestCase):
    def test_independent_mode_keeps_original_seed_sequence(self):
        old = random.Random(2026)
        model = FrameLoss(3, 1, 2026)
        for i in range(5000):
            self.assertEqual(model.discard(i % 2), old.random() < .03)

    def test_burst_stays_on_its_direction(self):
        model = FrameLoss(3, 4, 2026)
        model.rng.random = Mock(side_effect=[0, .9, .9, .9])
        events = [model.discard(i) for i in [0, 1, 0, 0, 1, 0, 0]]
        self.assertEqual(events, [True, False, True, True, False, True, False])
        self.assertEqual(model.frames, [5, 2])
        self.assertEqual(model.drops, [4, 0])

    def test_percentage_is_frame_fraction(self):
        for burst in (1, 4, 8):
            model = FrameLoss(3, burst, 2026)
            total = 300000
            fraction = sum(model.discard(i % 2) for i in range(total)) / total
            self.assertAlmostEqual(fraction, .03, delta=.004)

    def test_limits(self):
        for rate in (-1, 101, float("nan")):
            with self.assertRaises(ValueError):
                FrameLoss(rate, 4, 0)
        with self.assertRaises(ValueError):
            FrameLoss(3, 0, 0)
        for rate in (0, 100):
            model = FrameLoss(rate, 4, 0)
            for i in range(50):
                self.assertEqual(model.discard(i % 2), rate == 100)


if __name__ == "__main__":
    unittest.main()
