"""HC-SR501 digital motion events for MicroPython and CircuitPython."""

import time

NONE = 0
MOTION_START = 1
MOTION_END = 2
HCSR501_WARMUP_MS = 60000


def _monotonic_ms():
    return int(time.monotonic() * 1000)


def _difference(now, start):
    return now - start


class Pir:
    """Poll a callable that returns a digital level (0 or 1)."""

    def __init__(self, read_pin, warmup_ms=HCSR501_WARMUP_MS, clock_ms=None, elapsed_ms=None):
        self._read = read_pin
        if clock_ms is not None:
            self._now = clock_ms
            self._elapsed = elapsed_ms or _difference
        elif hasattr(time, "ticks_ms"):
            self._now = time.ticks_ms
            self._elapsed = time.ticks_diff
        else:
            self._now = _monotonic_ms
            self._elapsed = _difference
        self.begin(warmup_ms)

    def begin(self, warmup_ms=HCSR501_WARMUP_MS):
        """Discard old state and start a fresh stabilization interval."""
        if warmup_ms < 0:
            raise ValueError("Warm-up must be nonnegative")
        self._started = self._now()
        self._warmup = warmup_ms
        self._level = None

    @property
    def ready(self):
        return self._level is not None

    @property
    def level(self):
        """Trusted level (0 or 1), or None during warm-up."""
        return self._level

    @property
    def motion(self):
        return self._level == 1

    def update(self):
        level = self._read()
        if level != 0 and level != 1:
            raise ValueError("PIR level must be 0 or 1")
        if self._level is None:
            if self._elapsed(self._now(), self._started) >= self._warmup:
                self._level = int(level)
            return NONE
        if level == self._level:
            return NONE
        self._level = int(level)
        return MOTION_START if level else MOTION_END
