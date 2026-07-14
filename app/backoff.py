import random
import time


class Backoff:
    """Exponential backoff with jitter: base * 2^attempt, capped."""

    def __init__(self, base: float = 0.5, cap: float = 30.0):
        self.base = base
        self.cap = cap
        self.attempt = 0

    def next_delay(self) -> float:
        delay = min(self.cap, self.base * (2 ** self.attempt))
        self.attempt += 1
        # keep a floor at half the delay so retries still spread out
        # without collapsing to near-zero waits
        return delay * random.uniform(0.5, 1.0)

    def sleep(self) -> None:
        time.sleep(self.next_delay())

    def reset(self) -> None:
        self.attempt = 0
