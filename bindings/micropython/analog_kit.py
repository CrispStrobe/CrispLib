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
