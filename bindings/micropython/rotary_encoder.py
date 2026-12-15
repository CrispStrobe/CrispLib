# SPDX-License-Identifier: MIT
"""Quadrature counting and an independent active-low switch debounce."""

_EDGES = (0, 1, -1, 0, -1, 0, 0, 1, 1, 0, 0, -1, 0, -1, 1, 0)


class QuadratureEncoder:
    def __init__(self, read_state, edges_per_detent=4):
        if not isinstance(edges_per_detent, int) or edges_per_detent not in (1, 2, 4):
            raise ValueError("use 1, 2, or 4 transitions per detent")
        self._read = read_state
        self._divisor = edges_per_detent
        self.reset()

    @property
    def position(self):
        return self._position

    def reset(self, position=0):
        """Mask interrupts while resetting an encoder in hard IRQ use."""
        if not isinstance(position, int) or not -32768 <= position <= 32767:
            raise ValueError("position must fit in a signed 16-bit integer")
        self._position = position
        self._partial = 0
        self._previous = self._read()

    def capture(self, pin=None):
        """IRQ handler. read_state must return AB in bits 0/1 without allocation."""
        current = self._read()
        previous = self._previous
        if current == previous:
            return
        self._previous = current
        edge = _EDGES[previous * 4 + current]
        if not edge:
            self._partial = 0
            return
        partial = self._partial + edge
        if partial == self._divisor or partial == -self._divisor:
            self._partial = 0
            position = self._position + edge
            if -32768 <= position <= 32767:
                self._position = position
        else:
            self._partial = partial


class DebouncedSwitch:
    def __init__(self, read_level, clock_ms, elapsed_ms, debounce_ms=20):
        if not isinstance(debounce_ms, int) or debounce_ms < 0:
            raise ValueError("debounce must be a nonnegative millisecond count")
        self._read = read_level
        self._clock = clock_ms
        self._elapsed = elapsed_ms
        self._debounce = debounce_ms
        self.pressed = self._candidate = not self._read()
        self._changed = self._clock()

    def update(self):
        sample = not self._read()
        now = self._clock()
        if sample != self._candidate:
            self._candidate = sample
            self._changed = now
        elif sample != self.pressed and self._elapsed(now, self._changed) >= self._debounce:
            self.pressed = sample
            return True
        return False
