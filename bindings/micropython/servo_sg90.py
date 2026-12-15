# SPDX-License-Identifier: MIT
"""Calibrated SG90 commands over a 50 Hz hardware PWM output."""


class ServoSG90:
    MIN_US = 544
    MAX_US = 2400
    FRAME_US = 20000

    def __init__(self, write_duty, min_us=1000, max_us=2000):
        """write_duty accepts 0..65535 for one PWM output configured at 50 Hz."""
        self._write_duty = write_duty
        self._pulse_us = None
        self.set_endpoints(min_us, max_us)
        self._write_duty(0)

    def set_endpoints(self, min_us, max_us):
        if not (isinstance(min_us, int) and isinstance(max_us, int) and
                self.MIN_US <= min_us < max_us <= self.MAX_US):
            raise ValueError("servo endpoints must be ordered within 544..2400 us")
        self._min_us = min_us
        self._max_us = max_us
        if self.attached:
            self.write_microseconds(max(min_us, min(max_us, self._pulse_us)))

    def attach(self):
        if not self.attached:
            self._set_pulse((self._min_us + self._max_us) // 2)

    def detach(self):
        self._write_duty(0)
        self._pulse_us = None

    @property
    def attached(self):
        return self._pulse_us is not None

    @property
    def pulse_us(self):
        return self._pulse_us

    def write_angle(self, degrees):
        if not isinstance(degrees, int) or not 0 <= degrees <= 180:
            raise ValueError("angle must be an integer from 0 to 180 degrees")
        span = self._max_us - self._min_us
        self.write_microseconds(self._min_us + (span * degrees + 90) // 180)

    def write_microseconds(self, pulse_us):
        if not self.attached:
            raise RuntimeError("attach the servo before writing a pulse")
        if not isinstance(pulse_us, int) or not self._min_us <= pulse_us <= self._max_us:
            raise ValueError("pulse is outside the calibrated range")
        self._set_pulse(pulse_us)

    def _set_pulse(self, pulse_us):
        self._write_duty((pulse_us * 65535 + self.FRAME_US // 2) // self.FRAME_US)
        self._pulse_us = pulse_us
