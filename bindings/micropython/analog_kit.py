"""ELEGOO kit calibration helpers for 10-bit ADC codes."""

_NTC_CODES = (89, 116, 150, 190, 235, 285, 339, 396, 454, 512, 568, 620, 669,
              714, 754, 789, 820, 847, 871, 891, 909, 924, 937, 948, 957)


def analog_scale(raw, zero, full):
    """Return 0..1000 from a calibrated 10-bit ADC input, clipping at the endpoints."""
    if not (0 <= raw <= 1023 and 0 <= zero <= 1023 and 0 <= full <= 1023) or zero == full:
        raise ValueError("Set distinct ADC endpoints in 0..1023")
    if full < zero:
        raw, zero, full = 1023 - raw, 1023 - zero, 1023 - full
    span = full - zero
    return max(0, min(1000, ((raw - zero) * 1000 + span // 2) // span))


def joystick_axis(raw, low=0, center=512, high=1023, dead_zone=20):
    """Return -1000..1000 with a dead zone in ADC counts around center."""
    if not (0 <= raw <= 1023 and 0 <= low < center < high <= 1023 and
            0 <= dead_zone < min(center - low, high - center)):
        raise ValueError("Set ordered axis endpoints and a valid dead zone")
    if raw < center - dead_zone:
        return -analog_scale(raw, center - dead_zone, low)
    if raw > center + dead_zone:
        return analog_scale(raw, center + dead_zone, high)
    return 0


def ntc_temperature(raw, high_side=True):
    """Return tenths of a degree C, or None outside the 10k/B3950 kit table."""
    if not 1 <= raw <= 1022:
        return None
    if not high_side:
        raw = 1024 - raw
    if raw < _NTC_CODES[0] or raw > _NTC_CODES[-1]:
        return None
    for index in range(1, len(_NTC_CODES)):
        upper = _NTC_CODES[index]
        if raw <= upper:
            lower = _NTC_CODES[index - 1]
            span = upper - lower
            return -200 + (index - 1) * 50 + ((raw - lower) * 50 + span // 2) // span


class _CalibratedInput:
    def __init__(self, read_adc10):
        self._read_adc10 = read_adc10
        self._points = None

    def raw(self):
        code = self._read_adc10()
        if not isinstance(code, int) or not 0 <= code <= 1023:
            raise ValueError("the ADC callback must return an integer from 0 to 1023")
        return code

    def calibrate(self, low, middle, high):
        """Store three (ADC count, reference unit) pairs in reference order."""
        points = tuple(tuple(point) for point in (low, middle, high))
        for adc, value in points:
            if not (isinstance(adc, int) and 0 <= adc <= 1023 and
                    isinstance(value, int) and 0 <= value <= 32767):
                raise ValueError("calibration pairs must be ADC 0..1023 and value 0..32767")
        (a, lo), (b, mid), (c, hi) = points
        if not ((a < b < c or a > b > c) and lo < mid < hi):
            raise ValueError("ADC codes must be monotonic and reference values must increase")
        self._points = points if a < c else tuple((1023 - adc, value) for adc, value in points)
        self._inverted = a > c

    def _value(self, raw):
        if self._points is None:
            raise RuntimeError("calibrate the sensor before reading physical units")
        if raw is None:
            raw = self.raw()
        elif not isinstance(raw, int) or not 0 <= raw <= 1023:
            raise ValueError("the ADC code must be an integer from 0 to 1023")
        if self._inverted:
            raw = 1023 - raw
        first, middle, last = self._points
        if raw <= first[0]:
            return first[1]
        if raw >= last[0]:
            return last[1]
        (low_adc, low), (high_adc, high) = (first, middle) if raw <= middle[0] else (middle, last)
        span = high_adc - low_adc
        return low + ((raw - low_adc) * (high - low) + span // 2) // span


class Photoresistor(_CalibratedInput):
    def lux(self, raw=None):
        """Return estimated whole lux using this photoresistor's measured curve."""
        return self._value(raw)


class WaterLevel(_CalibratedInput):
    def millimeters(self, raw=None):
        """Return estimated wet depth in millimeters using the measured probe curve."""
        return self._value(raw)
