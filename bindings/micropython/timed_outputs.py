# SPDX-License-Identifier: MIT
"""Cooperative GPIO pulses and hardware PWM notes."""

import time

if hasattr(time, "ticks_ms"):
    _clock = time.ticks_ms
    _elapsed = time.ticks_diff
else:
    try:
        from supervisor import ticks_ms as _clock
    except ImportError:
        def _clock():
            return int(time.monotonic() * 1000)

        def _elapsed(now, then):
            return now - then
    else:
        def _elapsed(now, then):
            return (now - then) & ((1 << 29) - 1)


class _Timed:
    def __init__(self):
        self._duration = 0

    def _schedule(self, milliseconds):
        self._started = _clock()
        self._duration = milliseconds

    def update(self):
        if self._duration and _elapsed(_clock(), self._started) >= self._duration:
            self.cancel()
        return self._duration != 0


class TimedOutput(_Timed):
    """write_level receives a boolean electrical level, with optional inversion."""

    def __init__(self, write_level, active_high=True):
        super().__init__()
        self._write_level = write_level
        self._active_high = bool(active_high)
        self.cancel()

    def set(self, enabled):
        self._duration = 0
        self._write_level(bool(enabled) == self._active_high)

    def pulse(self, milliseconds):
        if not isinstance(milliseconds, int) or not 1 <= milliseconds <= 5000:
            raise ValueError("pulse duration must be from 1 to 5000 ms")
        self.set(True)
        self._schedule(milliseconds)

    def cancel(self):
        self.set(False)


class PassiveBuzzer(_Timed):
    """Set frequency in Hz and duty as a 16-bit electrical PWM value."""

    def __init__(self, set_frequency, write_duty):
        super().__init__()
        self._set_frequency = set_frequency
        self._write_duty = write_duty
        self.cancel()

    def start(self, frequency, milliseconds):
        if not isinstance(frequency, int) or not 20 <= frequency <= 5000:
            raise ValueError("frequency must be from 20 to 5000 Hz")
        if not isinstance(milliseconds, int) or not 1 <= milliseconds <= 2000:
            raise ValueError("note duration must be from 1 to 2000 ms")
        self._set_frequency(frequency)
        self._write_duty(32768)
        self._schedule(milliseconds)

    def cancel(self):
        self._duration = 0
        self._write_duty(0)
