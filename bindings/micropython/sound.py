"""Peak-to-peak windows and optional comparator input for kit sound modules."""

WAIT = 0
WINDOW = 1
START = 2
END = 3
MAX_SAMPLES = 256


class Sound:
    """Use ADC and comparator callbacks. Feed one sample per sample() call."""

    def __init__(self, read_analog=None, read_digital=None, *, active_high=True,
                 samples=32, trigger=4096, release=1024):
        if read_analog is None and read_digital is None:
            raise ValueError("Connect AO or DO")
        if active_high not in (0, 1):
            raise ValueError("Comparator polarity must be 0 or 1")
        self._analog = read_analog
        self._digital = read_digital
        self._active_high = active_high
        if read_analog is not None:
            self.window(samples, trigger, release)
        else:
            self._peak = None
            self._active = False

    def window(self, samples, trigger, release):
        if self._analog is None:
            raise RuntimeError("AO is unavailable")
        if not isinstance(samples, int) or not 2 <= samples <= MAX_SAMPLES:
            raise ValueError("Sample count must be between 2 and 256")
        if not isinstance(trigger, int) or not isinstance(release, int) or not 0 <= release < trigger:
            raise ValueError("Require 0 <= release < trigger")
        self._samples = samples
        self._trigger = trigger
        self._release = release
        self._count = 0
        self._peak = None
        self._active = False

    def analog(self):
        if self._analog is None:
            return None
        value = self._analog()
        if not isinstance(value, int) or value < 0:
            raise ValueError("ADC callback must return a nonnegative integer")
        return value

    def sample(self):
        value = self.analog()
        if value is None:
            raise RuntimeError("AO is unavailable")
        if self._count == 0:
            self._minimum = self._maximum = value
        else:
            self._minimum = min(self._minimum, value)
            self._maximum = max(self._maximum, value)
        self._count += 1
        if self._count < self._samples:
            return WAIT
        self._count = 0
        self._peak = self._maximum - self._minimum
        if not self._active and self._peak >= self._trigger:
            self._active = True
            return START
        if self._active and self._peak <= self._release:
            self._active = False
            return END
        return WINDOW

    @property
    def peak(self):
        """Last completed peak-to-peak count, or None before any result."""
        return self._peak

    @property
    def active(self):
        return self._active

    def comparator(self):
        if self._digital is None:
            return None
        level = self._digital()
        if level not in (0, 1):
            raise ValueError("Comparator callback must return 0 or 1")
        return level == self._active_high
