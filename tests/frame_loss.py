"""Directional loss process for isolated Ethernet emulation."""
import random


class FrameLoss:
    def __init__(self, percent, burst, seed):
        if not 0 <= percent <= 100 or not isinstance(burst, int) or burst < 1:
            raise ValueError("invalid loss percentage or burst length")
        p = percent / 100
        # A decision consumes one delivered frame or a block of lost frames.
        # Solve p = q * burst / (1 - q + q * burst) for the start probability.
        self.probability = p / (burst - (burst - 1) * p)
        self.burst = burst
        self.rng = random.Random(seed)
        self.remaining = [0, 0]
        self.frames = [0, 0]
        self.drops = [0, 0]

    def discard(self, direction):
        self.frames[direction] += 1
        if not self.remaining[direction]:
            if self.rng.random() >= self.probability:
                return False
            self.remaining[direction] = self.burst
        self.remaining[direction] -= 1
        self.drops[direction] += 1
        return True
