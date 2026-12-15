"""Scan the passive ELEGOO keypad with MicroPython or CircuitPython GPIO."""

import time

KIT_LAYOUT = "123A456B789C*0#D"


def _monotonic_ms():
    if hasattr(time, "monotonic_ns"):
        return time.monotonic_ns() // 1000000
    return int(time.monotonic() * 1000)


def _difference(now, start):
    return now - start


class Keypad4x4:
    """Each row callback selects output-low or high impedance."""

    def __init__(self, rows, columns, layout=KIT_LAYOUT, debounce_ms=20,
                 hold_ms=500, settle=None, clock_ms=None, elapsed_ms=None):
        if len(rows) != 4 or len(columns) != 4 or len(layout) != 16:
            raise ValueError("Provide four rows, four columns and 16 key labels")
        if debounce_ms < 0 or hold_ms <= 0:
            raise ValueError("Invalid keypad event timing")
        self._rows = tuple(rows)
        self._columns = tuple(columns)
        self.layout = tuple(layout)
        self._debounce = debounce_ms
        self._hold = hold_ms
        self._settle = settle
        if clock_ms is not None:
            self._now = clock_ms
            self._elapsed = elapsed_ms or _difference
        elif hasattr(time, "ticks_ms"):
            self._now = time.ticks_ms
            self._elapsed = time.ticks_diff
        else:
            self._now = _monotonic_ms
            self._elapsed = _difference

        self.down = 0
        self._candidate = 0
        self._changed = self._now()
        self._held = 0
        self._started = [self._changed] * 16
        for drive in self._rows:
            drive(False)

    def labels(self, mask):
        return tuple(self.layout[index] for index in range(16) if mask & (1 << index))

    def _scan(self):
        observed = []
        mask = 0
        for index, drive in enumerate(self._rows):
            columns = 0
            try:
                drive(True)
                if self._settle is not None:
                    self._settle()
                for column, read in enumerate(self._columns):
                    if not read():
                        columns |= 1 << column
            finally:
                drive(False)
            for prior in observed:
                common = prior & columns
                if common & (common - 1):
                    return None
            observed.append(columns)
            mask |= columns << (4 * index)
        return mask

    def update(self):
        """Return (pressed, released, held) masks for this scan."""
        observed = self._scan()
        now = self._now()
        if observed is None:
            self._candidate = self.down
            self._changed = now
            for index in range(16):
                if self.down & (1 << index) and not self._held & (1 << index):
                    self._started[index] = now
            return 0, 0, 0
        if observed != self._candidate:
            self._candidate = observed
            self._changed = now
        if self._elapsed(now, self._changed) < self._debounce:
            return 0, 0, 0

        pressed = observed & ~self.down
        released = self.down & ~observed
        self.down = observed
        self._held &= observed
        held = 0
        for index in range(16):
            bit = 1 << index
            if pressed & bit:
                self._started[index] = now
            elif observed & bit and not self._held & bit:
                if self._elapsed(now, self._started[index]) >= self._hold:
                    held |= bit
        self._held |= held
        return pressed, released, held
